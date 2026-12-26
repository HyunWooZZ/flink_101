package quest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"flink101/internal/chaos"
	"flink101/internal/truth"
)

func repoLevels(t *testing.T) (string, []*Level) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(levels) == 0 {
		t.Fatal("no levels found")
	}
	return root, levels
}

// TestLevelFiles checks every real level definition for mistakes that would
// otherwise only show up when a learner (or CI) plays the level.
func TestLevelFiles(t *testing.T) {
	root, levels := repoLevels(t)
	types := []string{"tutorial", "mission", "boss", "quiz", "exploration"}
	seen := map[string]bool{}
	for _, l := range levels {
		t.Run(l.ID, func(t *testing.T) {
			if l.ID == "" || l.Title == "" || l.Book == "" || l.Act == 0 {
				t.Errorf("level needs id, act, title, and book")
			}
			if _, err := os.Stat(filepath.Join(root, l.Guide)); err != nil {
				t.Errorf("guide %s: %v", l.Guide, err)
			}
			for _, c := range l.Needs {
				if !slices.Contains(Components, c) {
					t.Errorf("needs unknown component %q (known: %v)", c, Components)
				}
			}
			sections, err := readNotes(l.NotesPath())
			if err != nil {
				t.Fatalf("notes: %v", err)
			}
			for _, q := range l.Quests {
				if seen[q.ID] {
					t.Errorf("duplicate quest id %s", q.ID)
				}
				seen[q.ID] = true
				if !strings.HasPrefix(q.ID, l.ID+"-") {
					t.Errorf("quest %s is not one of %s", q.ID, l.ID)
				}
				if !slices.Contains(types, q.Type) {
					t.Errorf("%s: unknown type %q", q.ID, q.Type)
				}
				if q.Points <= 0 || q.Title == "" || q.Goal == "" {
					t.Errorf("%s: needs points, title, and goal", q.ID)
				}
				for _, h := range slices.Concat(q.Predict, q.Answer) {
					if _, ok := sections[h]; !ok {
						t.Errorf("%s: NOTES.md has no section %q", q.ID, h)
					}
				}
				graded := q.Type == "mission" || q.Type == "boss"
				if graded && len(q.Hints) == 0 {
					t.Errorf("%s: missions and boss fights need hints", q.ID)
				}
				if graded && q.Run == nil {
					t.Errorf("%s: missions and boss fights need a run", q.ID)
				}
				if q.Type == "boss" && len(q.Chaos) == 0 {
					t.Errorf("%s: a boss fight needs chaos", q.ID)
				}
				if !graded && len(q.Answer) == 0 {
					t.Errorf("%s: a %s is graded by its notes, so it needs answer", q.ID, q.Type)
				}
				if c := q.Compare; c != nil {
					i := slices.IndexFunc(l.Quests, func(o Quest) bool { return o.ID == c.Quest })
					if i < 0 || l.Quests[i].Run == nil || c.Runs < 1 || q.Type != "exploration" {
						t.Errorf("%s: compare needs an exploration, a quest of the level with a run, and runs", q.ID)
					}
				}
				// Nobody can tell from outside whether notes are right, so the
				// course has to say what they could have found.
				if !graded && strings.TrimSpace(q.Review) == "" {
					t.Errorf("%s: a %s is graded by its notes, so it needs a review to compare them with", q.ID, q.Type)
				}
				checkChaos(t, &q)
				for _, s := range q.SLOs {
					if !slices.Contains(SLINames, s.SLI) {
						t.Errorf("%s: unknown SLI %q", q.ID, s.SLI)
					}
					if plainSLOs[s.SLI] == "" {
						t.Errorf("%s: SLI %s has no plain words in brief.go", q.ID, s.SLI)
					}
					if s.Op != "<=" && s.Op != ">=" {
						t.Errorf("%s: SLO %s has op %q, want <= or >=", q.ID, s.SLI, s.Op)
					}
					if s.Why == "" {
						t.Errorf("%s: SLO %s needs a why", q.ID, s.SLI)
					}
				}
				if q.Run != nil {
					checkRun(t, root, l, &q)
				}
			}
		})
	}
}

func checkChaos(t *testing.T, q *Quest) {
	for _, c := range q.Chaos {
		if !slices.Contains(ChaosActions, c.Action) {
			t.Errorf("%s: unknown chaos action %q", q.ID, c.Action)
		}
		if q.Run == nil {
			t.Errorf("%s: chaos needs a run", q.ID)
			return
		}
		switch c.Action {
		case "set_dials":
			b, _ := json.Marshal(c.Dials)
			board, _ := chaos.NewBoard(chaos.Dials{SchemaVersion: 1})
			if len(c.Dials) == 0 {
				t.Errorf("%s: set_dials needs dials", q.ID)
			} else if _, err := board.Patch(b); err != nil {
				t.Errorf("%s: set_dials %s: %v", q.ID, b, err)
			}
		case "upgrade_job":
			if q.Run.Upgrade == "" {
				t.Errorf("%s: upgrade_job needs the run's upgrade", q.ID)
			}
		case "publish_rule":
			if q.Run.Rules == nil || c.MinAmount <= 0 || c.Lead.Duration <= 0 {
				t.Errorf("%s: publish_rule needs the run's rules, min_amount, and lead", q.ID)
			}
		case "upgrade_players":
			if q.Run.Profiles == "" || c.Lead.Duration <= 0 {
				t.Errorf("%s: upgrade_players needs the run's profiles and lead", q.ID)
			}
		case "register_players":
			if !q.Run.LateProfiles {
				t.Errorf("%s: register_players needs the run's late_profiles", q.ID)
			}
		case "grow_topic":
			if c.Count <= int(q.Run.Topic.Partitions) {
				t.Errorf("%s: a topic of %d partitions cannot grow to %d", q.ID, q.Run.Topic.Partitions, c.Count)
			}
		case "set_service":
			if q.Run.Service == nil {
				t.Errorf("%s: set_service needs the run's service", q.ID)
			}
		case "scale_taskmanagers":
			if c.Count < 1 || c.Count > 4 {
				t.Errorf("%s: %d TaskManagers do not fit the lab", q.ID, c.Count)
			}
		case "upgrade_deployment", "kill_app_jobmanager":
			if q.Run.Kind != "operator" {
				t.Errorf("%s: %s needs an operator run", q.ID, c.Action)
			}
		}
	}
}

func checkRun(t *testing.T, root string, l *Level, q *Quest) {
	r := q.Run
	exists := func(what, path string) {
		if path == "" {
			t.Errorf("%s: the run needs %s", q.ID, what)
		} else if _, err := os.Stat(filepath.Join(root, path)); err != nil {
			t.Errorf("%s: %s: %v", q.ID, what, err)
		}
	}
	if len(q.SLOs) == 0 {
		t.Errorf("%s: a run without SLOs cannot fail", q.ID)
	}
	if r.Rate <= 0 || r.Timeout.Duration <= 0 || r.DrainTimeout.Duration <= 0 {
		t.Errorf("%s: the run needs rate, timeout, and drain_timeout", q.ID)
	}
	if r.Config != "" {
		if _, err := readConfig(root, r.Config); err != nil {
			t.Errorf("%s: config: %v", q.ID, err)
		}
	}
	switch r.Kind {
	case "cdc":
		exists("script", r.Script)
		if !slices.Contains(l.Needs, "lakehouse") || r.Players <= 0 || r.Changes <= 0 || !strings.Contains(r.Table, ".") {
			t.Errorf("%s: a cdc run needs players, changes, a table with a namespace, and lakehouse in needs", q.ID)
		}
		return
	case "operator":
		exists("deployment", r.Deployment)
		if !slices.Contains(l.Needs, "operator") {
			t.Errorf("%s: an operator run needs operator in needs", q.ID)
		}
	case "backfill":
		if len(q.Chaos) > 0 {
			t.Errorf("%s: a backfill's traffic is over before the job starts, so chaos would miss it", q.ID)
		}
	case "":
	default:
		t.Errorf("%s: unknown run kind %q", q.ID, r.Kind)
	}
	switch {
	case r.Script != "":
		exists("script", r.Script)
	case r.Blank:
		if _, err := os.Stat(filepath.Join(root, r.Program)); r.Program == "" || err == nil {
			t.Errorf("%s: %q is blank, so the learner creates it, and the repository must not have it", q.ID, r.Program)
		}
	default:
		exists("program", r.Program)
		if r.Program != "" {
			exists("program's build file", filepath.Join(r.Program, "build.gradle.kts"))
		}
	}
	for what, slis := range map[string][]string{
		"dead_letters": {"wrong_dead_letters"}, "metric": {"metric_peak"}, "blank": {"passed_tests"}, "kind backfill": {"finished"},
	} {
		has := map[string]bool{"dead_letters": r.DeadLetters != nil, "metric": r.Metric != "", "blank": r.Blank, "kind backfill": r.Kind == "backfill"}[what]
		for _, sli := range slis {
			if graded := slices.ContainsFunc(q.SLOs, func(s SLO) bool { return s.SLI == sli }); graded != has {
				t.Errorf("%s: %s and an SLO on %s go together", q.ID, what, sli)
			}
		}
	}
	if r.Upgrade != "" {
		exists("upgrade", r.Upgrade)
	}
	if r.Topic.Name == "" || r.Topic.Partitions <= 0 || r.Output.Name == "" || r.Output.Partitions <= 0 || r.Events <= 0 {
		t.Errorf("%s: the run needs events, and topic and output with partitions", q.ID)
	}
	if truth.Funcs[r.Truth] == nil {
		t.Errorf("%s: unknown truth %q", q.ID, r.Truth)
	}
	if r.Mode != "upsert" && r.Mode != "append" {
		t.Errorf("%s: mode is %q, want upsert or append", q.ID, r.Mode)
	}
	needs := map[string][]string{"windows": {"window", "grace"}, "leaderboard": {"window", "grace"}, "sessions": {"gap", "grace"},
		"abandoned": {"limit", "grace"}, "matches": {"limit"}, "tier_purchases": {"grace"}, "badges": {"grace"}}
	have := map[string]Duration{"window": r.Window, "gap": r.Gap, "limit": r.Limit, "grace": r.Grace}
	for _, n := range needs[r.Truth] {
		if have[n].Duration <= 0 {
			t.Errorf("%s: truth %s needs %s", q.ID, r.Truth, n)
		}
	}
	if r.Truth == "flagged" && r.Rules == nil || r.Truth == "tier_purchases" && r.Profiles == "" || r.Truth == "enriched" && r.Service == nil {
		t.Errorf("%s: truth %s needs rules, profiles, or service", q.ID, r.Truth)
	}
	length := trafficSeconds(q)
	if n := length * 1.1; n > r.Timeout.Seconds() {
		t.Errorf("%s: the traffic takes %.0f s, more than its timeout leaves room for", q.ID, n)
	}
	for _, c := range q.Chaos {
		if c.At.Seconds() > length {
			t.Errorf("%s: %s at %s comes after the traffic", q.ID, c.Action, c.At.Duration)
		}
	}
}

// trafficSeconds is how long the game servers need, with the rates that the
// chaos steps set on the way.
func trafficSeconds(q *Quest) float64 {
	left, rate, at := float64(q.Run.Events), q.Run.Rate, 0.0
	for _, c := range q.Chaos {
		next, ok := c.Dials["rate"]
		if !ok {
			continue
		}
		sent := rate * (c.At.Seconds() - at)
		if sent >= left {
			break
		}
		left, at = left-sent, c.At.Seconds()
		switch n := next.(type) {
		case int:
			rate = float64(n)
		case float64:
			rate = n
		}
	}
	return at + left/rate
}

// TestSpoilersStayOut checks that hints and reviews load from spoilers/, and
// that they cannot slip back into level.yaml or name a quest that is gone.
func TestSpoilersStayOut(t *testing.T) {
	const level = "id: L9\nquests:\n  - id: L9-1\n    goal: Do it.\n"
	cases := []struct{ name, level, spoilers, err string }{
		{"in spoilers", level, "L9-1:\n  hints: [First.]\n  review: Done.\n", ""},
		{"hints in level.yaml", level + "    hints: [First.]\n", "{}\n", "hints"},
		{"unknown quest", level, "L9-7:\n  review: Done.\n", "L9-7"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			for path, text := range map[string]string{"levels/L9-x/level.yaml": c.level, "spoilers/L9-x.yaml": c.spoilers} {
				p := filepath.Join(root, path)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			levels, err := LoadLevels(root)
			if c.err != "" {
				if err == nil || !strings.Contains(err.Error(), c.err) {
					t.Fatalf("got error %v, want one about %q", err, c.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if q := levels[0].Quests[0]; len(q.Hints) != 1 || q.Review != "Done." {
				t.Errorf("hints %q and review %q did not load", q.Hints, q.Review)
			}
		})
	}
}

func TestReadConfig(t *testing.T) {
	root := t.TempDir()
	write := func(s string) {
		if err := os.WriteFile(filepath.Join(root, "f.yaml"), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("# a comment\nstate.backend.type: rocksdb\nexecution.checkpointing.interval: 10s\nx: true\n")
	got, err := readConfig(root, "f.yaml")
	if err != nil || got["state.backend.type"] != "rocksdb" || got["x"] != "true" || len(got) != 3 {
		t.Errorf("got %v, %v", got, err)
	}
	write("state:\n  backend: rocksdb\n")
	if _, err := readConfig(root, "f.yaml"); err == nil {
		t.Error("nested options are not flat option names")
	}
}

// TestHealthAddsUpLives: a JobManager that restarts, or an upgrade, starts
// the counters again.
func TestHealthAddsUpLives(t *testing.T) {
	h := newHealth()
	h.observe("a", counts{completed: 3})
	h.observe("a", counts{restarts: 1, restored: 1, completed: 5})
	h.observe("a", counts{restored: 1, completed: 1}) // a new JobManager
	h.observe("b", counts{restored: 1})               // an upgraded job
	h.observe("b@2", counts{restored: 1})             // which its JobManager lost before a checkpoint
	h.observe("b@2", counts{restored: 1, completed: 2})
	if got := h.total(); got != (counts{restarts: 1, restored: 4, completed: 8}) {
		t.Errorf("got %+v", got)
	}
}

func TestHealthNoticesAFreshStart(t *testing.T) {
	cases := []struct {
		name  string
		lives [][]counts
		want  int
	}{
		{"recovers and is released from a savepoint", [][]counts{{{completed: 3}}, {{}, {restored: 1}, {restored: 1, completed: 2}}, {{restored: 1}}}, 0},
		{"begins from nothing, then restores its own checkpoint", [][]counts{{{completed: 3}}, {{}, {completed: 2}, {restarts: 1, restored: 1, completed: 2}}, {{restored: 1}}}, 1},
		{"a stateless release", [][]counts{{{}}, {{}}}, 1},
		{"one life only", [][]counts{{{}, {completed: 4}}}, 0},
	}
	for _, c := range cases {
		h := newHealth()
		for i, life := range c.lives {
			for _, sample := range life {
				h.observe(string(rune('a'+i)), sample)
			}
		}
		if got := h.startedOver(); got != c.want {
			t.Errorf("%s: started over %d times, want %d", c.name, got, c.want)
		}
	}
}

// TestReadReports: Gradle's exit code says that tests failed; the reports say
// which, and how many did not.
func TestReadReports(t *testing.T) {
	dir := t.TempDir()
	const report = `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="job.X" tests="4" skipped="1" failures="1" errors="1">
  <testcase name="works()" classname="job.X"/>
  <testcase name="counts()" classname="job.X"><failure message="expected: &lt;4&gt; but was: &lt;2&gt;&#10;more" type="E">trace</failure></testcase>
  <testcase name="breaks()" classname="job.X"><error message="boom" type="E">trace</error></testcase>
  <testcase name="later()" classname="job.X"><skipped/></testcase>
</testsuite>`
	if err := os.WriteFile(filepath.Join(dir, "TEST-job.X.xml"), []byte(report), 0o644); err != nil {
		t.Fatal(err)
	}
	got, names, err := readReports(dir)
	if err != nil || got != (tests{passed: 1, failed: 2}) {
		t.Errorf("got %+v, %v", got, err)
	}
	if want := []string{"job.X.counts: expected: <4> but was: <2>", "job.X.breaks: boom"}; !slices.Equal(names, want) {
		t.Errorf("got %q, want %q", names, want)
	}
	if got, _, err := readReports(t.TempDir()); err != nil || got != (tests{}) {
		t.Errorf("no reports: %+v, %v", got, err)
	}
}

func TestPerLevel(t *testing.T) {
	got := perLevel(map[string]map[string]string{
		"p1": {"level": "1", "coins": "10"}, "p2": {"level": "2", "coins": "5"}, "p3": {"level": "1", "coins": "7"},
	})
	if len(got) != 2 || got["1"]["players"] != "2" || got["1"]["coins"] != "17" || got["2"]["coins"] != "5" {
		t.Errorf("got %v", got)
	}
}
