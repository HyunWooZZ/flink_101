package quest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"gopkg.in/yaml.v3"

	"flink101/internal/chaos"
	"flink101/internal/flink"
	"flink101/internal/ledger"
	"flink101/internal/profiles"
	"flink101/internal/referee"
	"flink101/internal/sim"
	"flink101/internal/truth"
)

type Runner struct {
	Root     string
	Cluster  *Cluster
	Progress *Progress
	Out      io.Writer

	mu sync.Mutex // Out is shared by the traffic, the chaos, and the grader
}

func (r *Runner) printf(format string, a ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Fprintf(r.Out, format, a...)
}

// Check runs one quest and reports whether it passed. prepared reports that
// a prediction is still to be written, which does not count as an attempt.
// Errors are reserved for problems with the environment, not with the
// learner's solution.
func (r *Runner) Check(ctx context.Context, l *Level, q *Quest) (passed, prepared bool, sli map[string]float64, err error) {
	missing, err := missingSections(l.NotesPath(), q.Predict)
	if err != nil {
		return false, false, nil, err
	}
	if len(missing) > 0 {
		r.printf("✋ Write your prediction first: section %[2]s in %[1]s\n", rel(r.Root, l.NotesPath()), quoteAll(missing))
		return false, true, nil, nil
	}

	passed = true
	if q.Run != nil {
		for _, c := range l.Needs {
			if err := r.start(ctx, c); err != nil {
				return false, false, nil, err
			}
		}
		if passed, sli, err = r.run(ctx, q); err != nil {
			return false, false, nil, err
		}
	}

	if c := q.Compare; c != nil {
		if n := r.Progress.runs(c.Quest, l.after(c.Quest, q.ID)); n < c.Runs {
			r.printf("🔬 These notes compare runs: play %s. So far: %d\n", c.want(l, q), n)
			passed = false
		}
	}
	missing, err = missingSections(l.NotesPath(), q.Answer)
	if err != nil {
		return false, false, nil, err
	}
	if len(missing) > 0 {
		r.printf("📝 Notes still empty: %s\n", quoteAll(missing))
		passed = false
	}
	return passed, false, sli, nil
}

// start brings up an optional component with scripts/cluster.sh, which
// returns at once when it is already running.
func (r *Runner) start(ctx context.Context, component string) error {
	r.printf("🧩 Starting %s\n", component)
	cmd := exec.CommandContext(ctx, filepath.Join(r.Root, "scripts", "cluster.sh"), "start", component)
	cmd.Dir, cmd.Stdout, cmd.Stderr = r.Root, r.Out, r.Out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("start %s: %w", component, err)
	}
	return nil
}

// play is one run in progress.
type play struct {
	*Runner
	q     *Quest
	run   *Run
	fl    *flink.Client
	board *chaos.Board
	start time.Time

	mu  sync.Mutex
	job string // the job that runs now; an upgrade replaces it
	// savepoints are what the upgrades left in the bucket.
	savepoints []string
	failed     string // why the play cannot go on
	rules      []truth.Rule
	upgrades   []truth.Upgrade
	// registered is when the profiles of new players were published late.
	registered time.Time
	service    *profiles.Service
	health     health
	metric     float64          // the highest value of the run's Metric
	dead       *referee.Watcher // the dead-letter topic, or nil
	poison     map[uint64]int   // what belongs in it, by hash
	tests      *tests           // nil without unit tests
}

// counts are the JobManager's counters about a job.
type counts struct{ restarts, restored, completed, failed int }

// health is what quest saw of the job while it ran. The JobManager starts
// counting again when it crashes or an upgrade replaces the job, so quest
// samples it every second and adds the lives up.
type health struct {
	life            string  // the job, and since when this JobManager has it
	before, now     counts  // earlier lives, and this one
	state, uploaded []int64 // bytes of each completed checkpoint, in order
	over            int     // earlier lives that started over
	later, fresh    bool    // this life is not the first; it began from nothing
	slowest         time.Duration
	seen            map[string]bool // job and checkpoint ID
}

func newHealth() health { return health{seen: map[string]bool{}} }

func (h *health) total() counts {
	return counts{
		h.before.restarts + h.now.restarts, h.before.restored + h.now.restored,
		h.before.completed + h.now.completed, h.before.failed + h.now.failed,
	}
}

// observe takes one sample of a life's counters.
func (h *health) observe(life string, c counts) {
	if life != h.life || c.completed < h.now.completed || c.restored < h.now.restored {
		h.before, h.over = h.total(), h.startedOver()
		if h.life != "" {
			h.later = true
		}
		h.life, h.now, h.fresh = life, counts{}, false
	}
	// A job that recovers says so before its first checkpoint.
	h.fresh = h.fresh || (c.restored == 0 && c.completed > 0)
	h.now = counts{max(h.now.restarts, c.restarts), c.restored, c.completed, max(h.now.failed, c.failed)}
}

// startedOver counts the lives after the first one that began from nothing,
// although an earlier one had state to hand over. Restores do not tell: a
// job that started over can still be restored later, from its own checkpoints.
func (h *health) startedOver() int {
	if h.later && (h.fresh || h.now.restored == 0) {
		return h.over + 1
	}
	return h.over
}

func (p *play) currentJob() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.job
}

func (p *play) fail(format string, a ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failed == "" {
		p.failed = fmt.Sprintf(format, a...)
	}
}

func (p *play) failure() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failed
}

// run plays a quest's run and grades it.
func (r *Runner) run(ctx context.Context, q *Quest) (bool, map[string]float64, error) {
	run := q.Run
	runDir := filepath.Join(r.Root, ".quest", "runs", q.ID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return false, nil, err
	}
	if run.Kind == "cdc" {
		return r.runCDC(ctx, q)
	}

	if run.Blank {
		if _, err := os.Stat(filepath.Join(r.Root, run.Program, "build.gradle.kts")); err != nil {
			r.printf("❌ There is no job in %s yet: it needs a build.gradle.kts and your code\n", run.Program)
			return false, nil, nil
		}
	}
	// Compile everything first: a typo should not cost a minute.
	program := run.Program
	if run.Script != "" {
		program = sqlRunner
	}
	jar, ok := r.build(ctx, program)
	if !ok {
		return false, nil, nil
	}
	if run.Upgrade != "" {
		if _, ok := r.build(ctx, run.Upgrade); !ok {
			return false, nil, nil
		}
	}

	results, found, err := r.test(ctx, run.Program, run.Upgrade)
	if err != nil {
		return false, nil, err
	}

	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	p := &play{Runner: r, q: q, run: run, fl: flink.New(flink.URL), board: board, health: newHealth()}
	if found {
		p.tests = &results
	}
	if err := p.prepare(ctx); err != nil {
		return false, nil, err
	}
	defer p.cleanUp(context.WithoutCancel(ctx))

	watch, err := referee.Watch(ctx, r.Cluster.Brokers, run.Output.Name)
	if err != nil {
		return false, nil, err
	}
	defer watch.Close()
	if run.DeadLetters != nil {
		if p.dead, err = referee.Watch(ctx, r.Cluster.Brokers, run.DeadLetters.Name); err != nil {
			return false, nil, err
		}
		defer p.dead.Close()
	}

	ledgerPath := filepath.Join(runDir, "ledger.csv")
	if run.Kind == "backfill" {
		return p.backfill(ctx, jar, ledgerPath, watch)
	}
	if run.Kind == "operator" {
		ok, err = p.deploy(ctx, jar)
	} else {
		ok, err = p.submit(ctx, jar, "")
	}
	if !ok || err != nil {
		return false, nil, err
	}

	sampleCtx, stopSampling := context.WithCancel(ctx)
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		p.sample(sampleCtx)
	}()
	defer func() { stopSampling(); <-sampled }()

	// Tasks that run have not necessarily read what is there already (the
	// first rule, the profiles). Give them a moment before the game starts.
	select {
	case <-ctx.Done():
		return false, nil, ctx.Err()
	case <-time.After(3 * time.Second):
	}

	completed := p.traffic(ctx, ledgerPath)
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	key := p.truth(rows)
	p.poison = truth.DeadLetters(rows)
	rep, err := p.drain(ctx, watch, key)
	if err != nil {
		return false, nil, err
	}
	if why := p.failure(); why != "" {
		r.printf("❌ %s\n", why)
		completed = 0
	}
	stopSampling()
	<-sampled
	sli := p.slis(rep, completed)
	return r.printSLOs(q, sli), sli, nil
}

// backfill plays the traffic first, and then a job that works through it once
// and ends.
func (p *play) backfill(ctx context.Context, jar, ledgerPath string, watch *referee.Watcher) (bool, map[string]float64, error) {
	completed := p.traffic(ctx, ledgerPath)
	rows, err := ledger.Read(ledgerPath)
	if err != nil {
		return false, nil, err
	}
	key := p.truth(rows)
	if ok, err := p.launch(ctx, jar, ""); !ok || err != nil {
		return false, nil, err
	}
	p.printf("⏳ Waiting for the job to work through the topic and end\n")
	state := ""
	err = waitFor(ctx, p.run.DrainTimeout.Duration, func() (bool, error) {
		d, err := p.fl.Job(ctx, p.currentJob())
		if err != nil {
			return false, nil
		}
		state = d.State
		return !flink.Alive(state), nil
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return false, nil, err
	}
	finished := 0.0
	switch state {
	case "FINISHED":
		finished = 1
		p.printf("🏁 The job ended by itself\n")
		select { // until the watcher has read the last records
		case <-ctx.Done():
			return false, nil, ctx.Err()
		case <-time.After(3 * time.Second):
		}
	case "FAILED":
		p.printf("❌ The job is FAILED: %s\n", orNone(p.fl.Failure(ctx, p.currentJob())))
	default:
		p.printf("❌ The job is still %s after %s\n", orNone(state), p.run.DrainTimeout.Duration)
	}
	sli := p.slis(referee.Compare(watch.Emits(), key, referee.Mode(p.run.Mode)), completed)
	sli["finished"] = finished
	return p.printSLOs(p.q, sli), sli, nil
}

// prepare cleans up after earlier attempts and creates the run's topics.
func (p *play) prepare(ctx context.Context) error {
	r, run := p.Runner, p.run
	r.printf("🧹 Cancelling jobs from earlier attempts\n")
	if err := p.fl.CancelAll(ctx); err != nil {
		return fmt.Errorf("%w (is the lab up? `make up`, then `quest doctor`)", err)
	}
	if err := p.fl.DeleteJars(ctx); err != nil {
		return err
	}
	if err := r.removeDeployments(ctx); err != nil {
		return err
	}
	n := run.TaskManagers
	if n == 0 {
		n = defaultTaskManagers
	}
	if run.Kind == "operator" {
		n = 0 // the application cluster brings its own
	}
	if err := r.Cluster.ScaleTaskManagers(ctx, n); err != nil {
		return err
	}
	if err := p.waitTaskManagers(ctx, n); err != nil {
		return err
	}

	topics := []TopicSpec{run.Topic, run.Output}
	if run.DeadLetters != nil {
		topics = append(topics, *run.DeadLetters)
	}
	if run.Rules != nil {
		topics = append(topics, TopicSpec{Name: run.Rules.Topic, Partitions: 1})
	}
	if run.Profiles != "" {
		topics = append(topics, TopicSpec{Name: run.Profiles, Partitions: 2, Configs: map[string]string{"cleanup.policy": "compact"}})
	}
	for _, t := range topics {
		r.printf("🧹 Resetting topic %s\n", t.Name)
		if err := r.Cluster.ResetTopic(ctx, t); err != nil {
			return err
		}
	}
	if run.Rules != nil {
		if err := p.publishRule(ctx, run.Rules.MinAmount, time.Unix(0, 0)); err != nil {
			return err
		}
	}
	if run.Profiles != "" {
		// Players who are new tonight have none yet, if the run says so.
		known := func(id string) bool { return !run.LateProfiles || !truth.NewPlayer(id) }
		if err := p.publishProfiles(ctx, time.Now().Add(-time.Hour), known, truth.Tier); err != nil {
			return err
		}
	}
	if s := run.Service; s != nil {
		svc, err := profiles.Start(profiles.Addr, p.behavior(s.Latency.Duration, s.ErrorRatio))
		if err != nil {
			return fmt.Errorf("start the profile service: %w", err)
		}
		p.service = svc
	}
	return nil
}

// behavior is how the profile service answers, for as long as the run lasts.
func (p *play) behavior(latency time.Duration, errorRatio float64) profiles.Behavior {
	return profiles.Behavior{Latency: latency, ErrorRatio: errorRatio, Deleted: p.run.Service.Deleted}
}

func (p *play) waitTaskManagers(ctx context.Context, n int) error {
	last := ""
	err := waitFor(ctx, 3*time.Minute, func() (bool, error) {
		o, err := p.fl.Overview(ctx)
		if err != nil {
			last = err.Error()
			return false, nil
		}
		last = fmt.Sprintf("%d of %d TaskManagers are registered", o.TaskManagers, n)
		return o.TaskManagers == n && o.FreeSlots == o.Slots, nil
	})
	if err != nil {
		return fmt.Errorf("the Flink cluster is not ready: %s (%w; try `make status`)", last, err)
	}
	return nil
}

// cleanUp stops what the run started and gives back what it took, so that the
// lab is the same for whoever uses it next.
func (p *play) cleanUp(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if p.service != nil {
		p.service.Close()
	}
	if p.run.Kind == "operator" {
		if err := p.removeDeployments(ctx); err != nil {
			p.printf("⚠️  %v\n", err)
		}
	} else {
		if err := p.fl.CancelAll(ctx); err != nil {
			p.printf("⚠️  %v\n", err)
		}
		// Only now: until its next checkpoint, a job goes back to the savepoint
		// it started from.
		p.mu.Lock()
		savepoints := p.savepoints
		p.mu.Unlock()
		for _, sp := range savepoints {
			if err := p.fl.DeleteSavepoint(ctx, sp); err != nil {
				p.printf("⚠️  The savepoint %s is still there: %v\n", sp, err)
			}
		}
	}
	// Some runs change the size of the session cluster, or do without it.
	if err := p.Cluster.ScaleTaskManagers(ctx, defaultTaskManagers); err != nil {
		p.printf("⚠️  %v\n", err)
	}
}

// args are the program arguments every job gets.
func (p *play) args(ctx context.Context) ([]string, error) {
	run := p.run
	args := []string{"--brokers", p.Cluster.Internal, "--input", run.Topic.Name, "--output", run.Output.Name, "--group", "quest-" + strings.ToLower(p.q.ID)}
	if run.Rules != nil {
		args = append(args, "--rules", run.Rules.Topic)
	}
	if run.Profiles != "" && run.Script == "" {
		args = append(args, "--profiles", run.Profiles)
	}
	if run.DeadLetters != nil {
		args = append(args, "--dead-letters", run.DeadLetters.Name)
	}
	if run.Service != nil {
		ip, err := p.Cluster.NodeIP(ctx)
		if err != nil {
			return nil, err
		}
		_, port, _ := strings.Cut(profiles.Addr, ":")
		args = append(args, "--service", "http://"+ip+":"+port)
	}
	if run.Script != "" {
		b, err := os.ReadFile(filepath.Join(p.Root, run.Script))
		if err != nil {
			return nil, err
		}
		// A script starts with a comment, and Flink's ParameterTool takes a
		// value that starts with "--" for the next option's name.
		args = append(args, "--sql", "\n"+string(b))
	}
	return append(args, run.Args...), nil
}

// submit starts the job in jar, from a savepoint if one is given, and waits
// until all of it runs. ok is false (and the reason printed) when it does not.
func (p *play) submit(ctx context.Context, jar, savepoint string) (ok bool, err error) {
	if ok, err := p.launch(ctx, jar, savepoint); !ok || err != nil {
		return false, err
	}
	return p.waitRunning(ctx, p.currentJob(), 2*time.Minute), nil
}

// launch is submit without the waiting.
func (p *play) launch(ctx context.Context, jar, savepoint string) (ok bool, err error) {
	conf, err := readConfig(p.Root, p.run.Config)
	if err != nil {
		p.printf("❌ %v\n", err)
		return false, nil
	}
	args, err := p.args(ctx)
	if err != nil {
		return false, err
	}
	p.printf("🚀 Submitting %s to Flink\n", rel(p.Root, jar))
	id, err := p.fl.Upload(ctx, jar)
	if err != nil {
		return false, fmt.Errorf("upload %s: %w", jar, err)
	}
	job, err := p.fl.Run(ctx, id, flink.Submission{Args: args, Parallelism: p.run.Parallelism, Savepoint: savepoint, Config: conf})
	var refused *flink.Error
	if errors.As(err, &refused) {
		p.printf("❌ Flink refused the job: %s\n", refused.Message)
		return false, nil
	}
	if err != nil {
		return false, err
	}
	p.mu.Lock()
	p.job = job
	p.mu.Unlock()
	return true, nil
}

func (p *play) waitRunning(ctx context.Context, job string, timeout time.Duration) bool {
	state := ""
	err := waitFor(ctx, timeout, func() (bool, error) {
		d, err := p.fl.Job(ctx, job)
		if err != nil {
			return false, nil
		}
		state = d.State
		return d.Running() || !flink.Alive(state), nil
	})
	if err != nil || !flink.Alive(state) {
		p.printf("❌ The job is %s, not running: %s\n   More: %s/#/job/running/%s/exceptions\n",
			orNone(state), orNone(p.fl.Failure(ctx, job)), p.fl.Base, job)
		return false
	}
	p.printf("✅ The job runs: %s/#/job/running/%s\n", p.fl.Base, job)
	return true
}

// readConfig reads a flat YAML file of Flink options.
func readConfig(root, path string) (map[string]string, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		return nil, err
	}
	var raw map[string]any
	if err := yaml.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if _, nested := v.(map[string]any); nested {
			return nil, fmt.Errorf("%s: write %s as one flat option name per line, like execution.checkpointing.interval: 10s", path, k)
		}
		out[k] = fmt.Sprint(v)
	}
	return out, nil
}

// traffic plays the game servers and the chaos. It returns the "completed"
// SLI so far: whether every event was sent in time.
func (p *play) traffic(ctx context.Context, ledgerPath string) float64 {
	run := p.run
	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	p.printf("🎮 Game servers send %s events at %s/s into %s\n", thousands(run.Events), thousands(int64(run.Rate)), run.Topic.Name)
	p.start = time.Now()
	done := make(chan struct{})
	// Chaos steps finish even if the traffic ends first: half an upgrade
	// would leave no job to grade.
	go func() {
		defer close(done)
		for _, step := range p.q.Chaos {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(p.start.Add(step.At.Duration))):
			}
			msg, err := p.chaos(ctx, step)
			at := time.Since(p.start).Round(time.Second)
			if err != nil {
				p.printf("💥 t+%s %s failed: %v\n", at, step.Action, err)
				p.fail("the run's chaos step %s failed: %v", step.Action, err)
				continue
			}
			p.printf("💥 t+%s %s\n", at, msg)
		}
	}()
	err := produceTraffic(runCtx, p.Cluster.Brokers, run, p.board, ledgerPath)
	p.printf("📤 Game servers finished at t+%s\n", time.Since(p.start).Round(100*time.Millisecond))
	<-done
	if err != nil {
		p.printf("⏰ Traffic did not finish: %v\n", err)
		return 0
	}
	return 1
}

// chaos applies one step and says what happened.
func (p *play) chaos(ctx context.Context, step ChaosStep) (string, error) {
	switch step.Action {
	case "kill_taskmanager":
		return p.killTaskManager(ctx)
	case "kill_jobmanager":
		pod, err := p.Cluster.KillPod(ctx, jobManager)
		return "the JobManager crashed (" + pod + "); a new one takes over", err
	case "kill_app_jobmanager":
		pod, err := p.Cluster.KillPod(ctx, appJobManager)
		return "your application's JobManager crashed (" + pod + ")", err
	case "scale_taskmanagers":
		return fmt.Sprintf("the platform team set the cluster to %d TaskManagers", step.Count), p.Cluster.ScaleTaskManagers(ctx, step.Count)
	case "set_dials":
		b, _ := json.Marshal(step.Dials)
		_, err := p.board.Patch(b)
		return "game servers now play with " + string(b), err
	case "set_service":
		p.service.Set(p.behavior(step.Latency.Duration, step.ErrorRatio))
		return fmt.Sprintf("the profile service now takes %s and fails %s of requests", step.Latency.Duration, percent(step.ErrorRatio)), nil
	case "publish_rule":
		from := time.Now().Add(step.Lead.Duration)
		return fmt.Sprintf("fraud team published a rule: from %s on, flag purchases of %s or more", from.UTC().Format("15:04:05"), thousands(step.MinAmount)),
			p.publishRule(ctx, step.MinAmount, from)
	case "upgrade_players":
		from := time.Now().Add(step.Lead.Duration)
		p.mu.Lock()
		p.upgrades = append(p.upgrades, truth.Upgrade{ValidFrom: from.UTC().Truncate(time.Millisecond)})
		p.mu.Unlock()
		return fmt.Sprintf("three in ten players become platinum at %s", from.UTC().Format("15:04:05")),
			p.publishProfiles(ctx, from, truth.Upgraded, func(string) string { return truth.Platinum })
	case "register_players":
		err := p.publishProfiles(ctx, time.Now().Add(-time.Hour), truth.NewPlayer, truth.Tier)
		p.mu.Lock()
		p.registered = time.Now()
		p.mu.Unlock()
		return "the profiles of tonight's new players arrive", err
	case "grow_topic":
		return fmt.Sprintf("the platform team grew %s to %d partitions", p.run.Topic.Name, step.Count), p.Cluster.GrowTopic(ctx, p.run.Topic.Name, step.Count)
	case "upgrade_job":
		return p.upgradeJob(ctx)
	case "upgrade_deployment":
		return "release night: a new version of your deployment is applied", p.upgradeDeployment(ctx)
	}
	return "", fmt.Errorf("unknown chaos action %q", step.Action)
}

// killTaskManager crashes the TaskManager that runs most of the job: a crash
// of an idle one would test nothing.
func (p *play) killTaskManager(ctx context.Context) (string, error) {
	var tm flink.TaskManager
	err := waitFor(ctx, 30*time.Second, func() (bool, error) {
		tms, err := p.fl.TaskManagers(ctx)
		if err != nil || len(tms) == 0 || tms[0].FreeSlots == tms[0].Slots {
			return false, nil // the cluster is still recovering from the last one
		}
		tm = tms[0]
		return true, nil
	})
	if err != nil {
		return "", fmt.Errorf("no TaskManager runs the job: %w", err)
	}
	pod, err := p.Cluster.podAt(ctx, tm.Host())
	if err != nil {
		return "", err
	}
	return "a TaskManager that runs your job crashed (" + pod + "); Kubernetes starts a new one", p.Cluster.crash(ctx, pod)
}

// upgradeJob replaces the running job with the upgraded program, from a
// savepoint. A new version that does not start is the learner's problem to
// see, so it fails the play and not the environment.
func (p *play) upgradeJob(ctx context.Context) (string, error) {
	old := p.currentJob()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	sp, err := p.fl.StopWithSavepoint(ctx, old)
	if err != nil {
		p.fail("The running job could not be stopped with a savepoint: %v", err)
		return "upgrade: no savepoint", nil
	}
	p.mu.Lock()
	p.savepoints = append(p.savepoints, sp)
	p.mu.Unlock()
	jar := filepath.Join(p.Root, p.run.Upgrade, "build", "libs", filepath.Base(p.run.Upgrade)+".jar")
	ok, err := p.submit(ctx, jar, sp)
	if err != nil {
		return "", err
	}
	if !ok {
		p.fail("The new version did not start from the savepoint")
		return "upgrade: the new version did not start", nil
	}
	return "release: the job stopped with a savepoint, and the new version continues from it", nil
}

func (p *play) publishRule(ctx context.Context, min int64, from time.Time) error {
	p.mu.Lock()
	rule := truth.Rule{ID: fmt.Sprintf("rule-%d", len(p.rules)+1), MinAmount: min, ValidFrom: from.UTC().Truncate(time.Millisecond)}
	p.rules = append(p.rules, rule)
	p.mu.Unlock()
	return p.Cluster.write(ctx, p.run.Rules.Topic, map[string]any{rule.ID: rule})
}

// publishProfiles writes the tier that holds from from on, for the players
// that pick picks.
func (p *play) publishProfiles(ctx context.Context, from time.Time, pick func(id string) bool, tier func(id string) string) error {
	from = from.UTC().Truncate(time.Millisecond)
	w := sim.NewWorld(p.run.Seed, p.run.world(), 8)
	rows := map[string]any{}
	for i := range w.NumPlayers() {
		if id := w.PlayerID(i); pick(id) {
			rows[id] = map[string]any{"player_id": id, "tier": tier(id), "valid_from": from}
		}
	}
	return p.Cluster.write(ctx, p.run.Profiles, rows)
}

func (p *play) truth(rows []ledger.Row) referee.Truth {
	p.mu.Lock()
	defer p.mu.Unlock()
	return truth.Funcs[p.run.Truth](truth.Input{
		Rows: rows, Window: p.run.Window.Duration, Gap: p.run.Gap.Duration, Limit: p.run.Limit.Duration,
		Grace: p.run.Grace.Duration, Rules: p.rules, Upgrades: p.upgrades, Registered: p.registered,
		Deleted: p.run.Service != nil && p.run.Service.Deleted,
	})
}

// wrongDeadLetters counts the records that are not events and did not reach
// the dead-letter topic, and those that are there and should not be. A record
// that is there twice is fine: a crash can do that.
func (p *play) wrongDeadLetters() int {
	if p.dead == nil {
		return 0
	}
	got := map[uint64]bool{}
	for _, e := range p.dead.Emits() {
		got[ledger.Hash(e.Value)] = true
	}
	n := 0
	for h := range p.poison {
		if !got[h] {
			n++
		}
	}
	for h := range got {
		if p.poison[h] == 0 {
			n++
		}
	}
	return n
}

// drain waits until the output is right, the job is gone, or the drain
// timeout passes, and then a moment longer: a wrong job may still add
// duplicates to a result that was right.
func (p *play) drain(ctx context.Context, w *referee.Watcher, key referee.Truth) (referee.Report, error) {
	mode := referee.Mode(p.run.Mode)
	p.printf("⏳ Waiting for %s to hold all %s results\n", p.run.Output.Name, thousands(int64(len(key.Want))))
	var rep referee.Report
	dead := 0
	err := waitFor(ctx, p.run.DrainTimeout.Duration, func() (bool, error) {
		rep = referee.Compare(w.Emits(), key, mode)
		if rep.Right() && p.wrongDeadLetters() == 0 || p.failure() != "" {
			return true, nil
		}
		if p.run.Kind == "operator" {
			return false, nil // the operator decides whether it is gone
		}
		// A JobManager that restarts does not know its jobs for a moment.
		d, err := p.fl.Job(ctx, p.currentJob())
		if err == nil && !flink.Alive(d.State) {
			dead++
		}
		if dead > 3 {
			p.fail("The job is %s: %s", d.State, orNone(p.fl.Failure(ctx, p.currentJob())))
			return true, nil
		}
		return false, nil
	})
	if err != nil && !errors.Is(err, errWaitTimeout) {
		return rep, err
	}
	if rep.Right() {
		select {
		case <-ctx.Done():
			return rep, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	return referee.Compare(w.Emits(), key, mode), nil
}

// sample records the job's health every second until ctx is done.
func (p *play) sample(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		job := p.currentJob()
		if p.run.Kind == "operator" {
			job = p.findJob(ctx)
		}
		cp, err := p.fl.Checkpoints(ctx, job)
		if err != nil {
			continue
		}
		d, err := p.fl.Job(ctx, job)
		if err != nil {
			continue
		}
		restarts, _ := p.fl.Restarts(ctx, job)
		metric := 0.0
		if p.run.Metric != "" {
			metric, _, _ = p.fl.UserMetric(ctx, d, job, p.run.Metric)
		}
		p.mu.Lock()
		p.metric = max(p.metric, metric)
		h := &p.health
		h.observe(fmt.Sprintf("%s@%d", job, d.StartTime), counts{restarts, cp.Counts.Restored, cp.Counts.Completed, cp.Counts.Failed})
		for _, c := range slices.Backward(cp.History) { // oldest first
			id := fmt.Sprintf("%s/%d", job, c.ID)
			if c.Status != "COMPLETED" || c.IsSavepoint || h.seen[id] {
				continue
			}
			h.seen[id] = true
			h.state = append(h.state, c.StateSize)
			h.uploaded = append(h.uploaded, c.Size)
			h.slowest = max(h.slowest, time.Duration(c.DurationMs)*time.Millisecond)
		}
		p.mu.Unlock()
	}
}

// SLINames are what a run can be graded on.
var SLINames = []string{
	"completed", "missing_results", "wrong_results", "duplicate_results", "unexpected_results", "missing_columns",
	"result_delay_seconds", "restored_from_checkpoint", "started_over", "completed_checkpoints", "failed_checkpoints", "state_mb",
	"checkpoint_mb", "checkpoint_seconds", "restarts", "mismatched_rows", "freshness_seconds",
	"finished", "wrong_dead_letters", "metric_peak", "failed_tests", "passed_tests",
}

const mb = 1 << 20

func (p *play) slis(rep referee.Report, completed float64) map[string]float64 {
	p.mu.Lock()
	h := p.health
	svc := p.service
	metric := p.metric
	p.mu.Unlock()
	p.printf("⚖️  Grading: %s against what the game servers sent\n", p.run.Output.Name)
	if len(rep.NoColumns) > 0 {
		p.printf("❌ The results have no %s\n", strings.Join(rep.NoColumns, ", "))
	}
	delay := rep.Delay.Seconds()
	if !rep.Right() {
		delay = p.run.DrainTimeout.Seconds()
	}
	p.printf("\n   results wanted %d · records %d · missing %d · wrong %d · duplicates %d · unexpected %d · unreadable %d\n",
		rep.Wanted, rep.Records, rep.Missing, rep.Wrong, rep.Duplicates, rep.Unexpected, rep.Bad)
	if rep.Right() {
		p.printf("   slowest result: %s, %.1fs after it was due\n", rep.Worst, delay)
	}
	n := h.total()
	if p.run.Upgrade == "" && p.run.Kind == "" {
		// The metric lags, and stays behind when the machines that report
		// it are the ones that die. Every restore is a restart as well.
		n.restarts = max(n.restarts, n.restored)
	}
	state, upload := last(h.state)/mb, median(lastN(h.uploaded, 5))/mb
	p.printf("   checkpoints: %d completed, %d failed · state %.2f MB · typical upload %.2f MB · slowest %s · job restarts %d · restored %d · started over %d\n",
		n.completed, n.failed, state, upload, h.slowest.Round(10*time.Millisecond), n.restarts, n.restored, h.startedOver())
	if svc != nil {
		p.printf("   profile service: %d calls, %d failed, at most %d at once\n", svc.Calls.Load(), svc.Errors.Load(), svc.Peak.Load())
	}
	for _, s := range rep.Samples {
		p.printf("   e.g. %s\n", s)
	}
	if p.dead != nil {
		p.printf("   records that are not events: %d · in %s: %d · missing or out of place: %d\n",
			len(p.poison), p.run.DeadLetters.Name, len(p.dead.Emits()), p.wrongDeadLetters())
	}
	if p.run.Metric != "" {
		p.printf("   the job's metric %s: %.0f at its highest\n", p.run.Metric, metric)
	}
	sli := map[string]float64{
		"completed":                completed,
		"missing_results":          float64(rep.Missing),
		"wrong_results":            float64(rep.Wrong + rep.Bad),
		"duplicate_results":        float64(rep.Duplicates),
		"unexpected_results":       float64(rep.Unexpected),
		"missing_columns":          float64(len(rep.NoColumns)),
		"result_delay_seconds":     delay,
		"restored_from_checkpoint": float64(n.restored),
		"started_over":             float64(h.startedOver()),
		"completed_checkpoints":    float64(n.completed),
		"failed_checkpoints":       float64(n.failed),
		"state_mb":                 state,
		"checkpoint_mb":            upload,
		"checkpoint_seconds":       h.slowest.Seconds(),
		"restarts":                 float64(n.restarts),
		"wrong_dead_letters":       float64(p.wrongDeadLetters()),
		"metric_peak":              metric,
	}
	if p.tests != nil {
		sli[testsSLO.SLI] = float64(p.tests.failed)
	}
	if p.run.Blank {
		sli["passed_tests"] = 0
		if p.tests != nil {
			sli["passed_tests"] = float64(p.tests.passed)
		}
	}
	return sli
}

func last(xs []int64) float64 {
	if len(xs) == 0 {
		return 0
	}
	return float64(xs[len(xs)-1])
}

func lastN(xs []int64, n int) []int64 { return xs[max(0, len(xs)-n):] }

func median(xs []int64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(xs))
	return float64(s[len(s)/2])
}

func (r *Runner) printSLOs(q *Quest, sli map[string]float64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	tw := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "\n   SLI\tmeasured\tSLO\tresult")
	passed := true
	var missed []string
	for _, s := range q.graded(sli) {
		v := sli[s.SLI]
		ok := s.Met(v)
		passed = passed && ok
		mark := "✅"
		if !ok {
			mark = "❌"
			missed = append(missed, s.SLI)
		}
		fmt.Fprintf(tw, "   %s\t%s\t%s %s\t%s\n", s.SLI, fmtNum(v, s.Unit), s.Op, fmtNum(s.Target, s.Unit), mark)
	}
	tw.Flush()
	// For scripts/verify-level.sh: a wrong variant must miss the right SLO.
	path := filepath.Join(r.Root, ".quest", "runs", q.ID, "missed.txt")
	if err := os.WriteFile(path, []byte(strings.Join(missed, "\n")+"\n"), 0o644); err != nil {
		fmt.Fprintf(r.Out, "⚠️  %v\n", err)
	}
	return passed
}

var errWaitTimeout = errors.New("timed out")

// waitFor calls ok every second until it reports true or fails, or timeout
// passes (errWaitTimeout).
func waitFor(ctx context.Context, timeout time.Duration, ok func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		done, err := ok()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return errWaitTimeout
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func fmtNum(v float64, unit string) string {
	s := strconv.FormatFloat(v, 'f', -1, 64)
	if v != float64(int64(v)) {
		s = strconv.FormatFloat(v, 'f', 2, 64)
	}
	if unit != "" {
		s += " " + unit
	}
	return s
}

func quoteAll(xs []string) string {
	q := make([]string, len(xs))
	for i, x := range xs {
		q[i] = "\"## " + x + "\""
	}
	return strings.Join(q, ", ")
}

func rel(root, p string) string {
	if r, err := filepath.Rel(root, p); err == nil {
		return r
	}
	return p
}

func orNone(s string) string {
	if s == "" {
		return "(no reason given)"
	}
	return s
}
