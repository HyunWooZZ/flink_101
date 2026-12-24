// Package quest loads level definitions, runs quests against the local
// cluster, and keeps the learner's progress.
package quest

import (
	"bytes"
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Level struct {
	ID    string `yaml:"id"`
	Title string `yaml:"title"`
	Act   int    `yaml:"act"`
	Book  string `yaml:"book"`
	Guide string `yaml:"guide"`
	Notes string `yaml:"notes"`
	// SLA is the promise Partition Studio makes to another team in the story.
	// Quest SLOs are the internal targets that keep that promise.
	SLA    string  `yaml:"sla"`
	Quests []Quest `yaml:"quests"`
	// Needs lists optional lab components (see Components) that quest
	// starts before any quest of this level runs.
	Needs []string `yaml:"needs"`

	dir string
}

type Quest struct {
	ID     string `yaml:"id"`
	Type   string `yaml:"type"` // tutorial | mission | boss | quiz | exploration
	Title  string `yaml:"title"`
	Goal   string `yaml:"goal"`
	Points int    `yaml:"points"`
	// Read lists the guide's headings to read before this quest, without the
	// leading #s.
	Read []string `yaml:"read"`
	// Steps split a mission into parts a learner can finish one at a time.
	Steps []Step `yaml:"steps"`
	// Predict lists NOTES.md sections that must be written before a run.
	Predict []string `yaml:"predict"`
	// Answer lists NOTES.md sections that must be written to pass.
	Answer []string    `yaml:"answer"`
	Run    *Run        `yaml:"run"`
	SLOs   []SLO       `yaml:"slos"`
	Chaos  []ChaosStep `yaml:"chaos"`
	// Hints and Review live in spoilers/<level>.yaml, so that a learner who
	// opens level.yaml does not read them by accident.
	Hints  []string `yaml:"-"`
	Review string   `yaml:"-"`
}

// Run describes one play: a job of the learner's, the traffic it reads, and
// the answer key its output is compared with.
//
// Kind "job" (the default): quest builds Program (a Gradle subproject) into a
// jar, submits it to the session cluster, plays the game servers into Topic,
// and compares Output with Truth. With Script, the job is the learner's SQL,
// run by java/sqlrunner.
//
// Kind "operator": Program is given, and Deployment is the learner's
// FlinkDeployment; the Kubernetes operator runs it as an application cluster.
//
// Kind "cdc": quest changes the players table in PostgreSQL, and Script keeps
// the Iceberg table Table in step with it.
type Run struct {
	Kind       string `yaml:"kind"`
	Program    string `yaml:"program"`
	Script     string `yaml:"script"`
	Deployment string `yaml:"deployment"`
	// Upgrade is the program that upgrade_job starts from a savepoint of
	// the running one.
	Upgrade string `yaml:"upgrade"`
	// Config is the learner's Flink configuration for the job, a flat YAML
	// file of Flink option names.
	Config string `yaml:"config"`
	// Parallelism the job starts with; its own code may override it.
	Parallelism int `yaml:"parallelism"`
	// TaskManagers in the session cluster (2 slots each) when the run
	// starts. Defaults to 2.
	TaskManagers int `yaml:"taskmanagers"`
	// Args are extra program arguments.
	Args []string `yaml:"args"`

	Topic  TopicSpec `yaml:"topic"`
	Output TopicSpec `yaml:"output"`
	Events int64     `yaml:"events"`
	Rate   float64   `yaml:"rate"`
	Seed   int64     `yaml:"seed"`
	// Players is the size of the world, 10,000 by default.
	Players int `yaml:"players"`
	// Timeout is how long the traffic may take, DrainTimeout how long the
	// job may take after the last event.
	Timeout      Duration `yaml:"timeout"`
	DrainTimeout Duration `yaml:"drain_timeout"`

	// The game servers' dials when the run starts (internal/chaos).
	DuplicateRatio float64 `yaml:"duplicate_ratio"`
	PoisonRatio    float64 `yaml:"poison_ratio"`
	LateRatio      float64 `yaml:"late_ratio"`
	LateMaxDelayMs int     `yaml:"late_max_delay_ms"`
	HotKeyRatio    float64 `yaml:"hot_key_ratio"`

	// Truth names the answer key (internal/truth), and Mode how the output
	// is read: "upsert" (the newest record per key) or "append" (every
	// record, each wanted once).
	Truth  string   `yaml:"truth"`
	Mode   string   `yaml:"mode"`
	Window Duration `yaml:"window"`
	Gap    Duration `yaml:"gap"`
	Limit  Duration `yaml:"limit"`
	Grace  Duration `yaml:"grace"`

	// Rules is a topic of flagging rules; the first one, MinAmount, is
	// there before the job starts.
	Rules *RulesSpec `yaml:"rules"`
	// Profiles is a topic with every player's tier.
	Profiles string `yaml:"profiles"`
	// Service starts the player profile service.
	Service *ServiceSpec `yaml:"service"`

	// CDC runs only: Changes to a players table of Players rows, at Rate,
	// that Table must follow.
	Table   string `yaml:"table"`
	Changes int    `yaml:"changes"`
}

type RulesSpec struct {
	Topic     string `yaml:"topic"`
	MinAmount int64  `yaml:"min_amount"`
}

type ServiceSpec struct {
	Latency    Duration `yaml:"latency"`
	ErrorRatio float64  `yaml:"error_ratio"`
}

type TopicSpec struct {
	Name       string            `yaml:"name"`
	Partitions int32             `yaml:"partitions"`
	Configs    map[string]string `yaml:"configs"`
}

// Step is one part of a quest. Its code is marked TODO(<quest ID><step ID>),
// like TODO(L3-2b), and its SLOs (names of the quest's SLIs) tell the learner
// when it is done. SLOs no step names must hold in every step.
type Step struct {
	ID    string   `yaml:"id"`
	Title string   `yaml:"title"`
	SLOs  []string `yaml:"slos"`
}

// completedSLO is graded in every run, on top of the quest's own SLOs.
var completedSLO = SLO{SLI: "completed", Op: ">=", Target: 1, Why: "exits without error within the time limit"}

// SLO is one objective on one SLI measured by the referee.
type SLO struct {
	SLI    string  `yaml:"sli"`
	Op     string  `yaml:"op"` // "<=" or ">="
	Target float64 `yaml:"target"`
	Unit   string  `yaml:"unit"`
	Why    string  `yaml:"why"`
}

func (s SLO) Met(v float64) bool {
	if s.Op == ">=" {
		return v >= s.Target
	}
	return v <= s.Target
}

// ChaosStep is something that happens at a time after the traffic starts.
type ChaosStep struct {
	At Duration `yaml:"at"`
	// Action is one of ChaosActions.
	Action string `yaml:"action"`
	// Dials are generator dials set_dials changes from now on, by their
	// JSON names (internal/chaos).
	Dials map[string]any `yaml:"dials"`
	// Count is how many TaskManagers scale_taskmanagers leaves running.
	Count int `yaml:"count"`
	// Latency and ErrorRatio are how the profile service answers from now
	// on, for set_service.
	Latency    Duration `yaml:"latency"`
	ErrorRatio float64  `yaml:"error_ratio"`
	// MinAmount is the new rule's, for publish_rule. The rule holds for
	// events from Lead after now on.
	MinAmount int64    `yaml:"min_amount"`
	Lead      Duration `yaml:"lead"`
}

// ChaosActions are the actions a chaos step can name.
var ChaosActions = []string{
	"kill_taskmanager", "kill_jobmanager", "scale_taskmanagers", "set_dials", "upgrade_job",
	"publish_rule", "upgrade_players", "set_service", "upgrade_deployment", "kill_app_jobmanager",
}

type Duration struct{ time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	d.Duration = v
	return err
}

// decodeStrict rejects fields v does not have: a misspelled one, or hints and
// reviews put back into level.yaml.
func decodeStrict(b []byte, v any) error {
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	return d.Decode(v)
}

// loadSpoilers fills in the quests' hints and reviews from path, which holds
// them by quest ID.
func (l *Level) loadSpoilers(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	spoilers := map[string]struct {
		Hints  []string `yaml:"hints"`
		Review string   `yaml:"review"`
	}{}
	if err := decodeStrict(b, &spoilers); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for i := range l.Quests {
		q := &l.Quests[i]
		q.Hints, q.Review = spoilers[q.ID].Hints, spoilers[q.ID].Review
		delete(spoilers, q.ID)
	}
	for id := range spoilers {
		return fmt.Errorf("%s: %s has no quest %q", path, l.ID, id)
	}
	return nil
}

// LoadLevels reads every levels/*/level.yaml under root, with its hints and
// reviews from spoilers/, ordered by level number (L2 before L10).
func LoadLevels(root string) ([]*Level, error) {
	paths, err := filepath.Glob(filepath.Join(root, "levels", "*", "level.yaml"))
	if err != nil {
		return nil, err
	}
	var levels []*Level
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var l Level
		if err := decodeStrict(b, &l); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		l.dir = filepath.Dir(p)
		if err := l.loadSpoilers(filepath.Join(root, "spoilers", filepath.Base(l.dir)+".yaml")); err != nil {
			return nil, err
		}
		levels = append(levels, &l)
	}
	// IDs are "L<n>" without leading zeros, so a shorter ID is a smaller number.
	slices.SortFunc(levels, func(a, b *Level) int {
		return cmp.Or(cmp.Compare(len(a.ID), len(b.ID)), strings.Compare(a.ID, b.ID))
	})
	return levels, nil
}

// Find returns the quest with the given ID and its level.
func Find(levels []*Level, id string) (*Level, *Quest, error) {
	for _, l := range levels {
		for i := range l.Quests {
			if strings.EqualFold(l.Quests[i].ID, id) {
				return l, &l.Quests[i], nil
			}
		}
	}
	return nil, nil, fmt.Errorf("no quest %q (see `quest status`)", id)
}

func (l *Level) NotesPath() string { return filepath.Join(l.dir, l.Notes) }
