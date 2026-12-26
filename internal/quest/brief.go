package quest

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// A brief is what `quest show` prints: everything a learner needs while
// working on one quest, on one screen. What can be read from the level files
// (traffic, SLOs, where the TODOs are) is, so it cannot drift from what
// `quest check` plays and grades.

// guideSite is where the docs workflow publishes docs/ (mkdocs.yml, site_url).
const guideSite = "https://hyunwoozz.github.io/flink_101/"

// Icons mark quest types in `quest status` and `quest show`.
var Icons = map[string]string{"tutorial": "🟢", "mission": "🔵", "boss": "💀", "quiz": "🧠", "exploration": "🗺️"}

// Todo is one TODO(<tag>) comment in a level's files.
type Todo struct {
	Tag  string // quest ID, plus the step's ID if it has one: L3-2b
	File string // relative to the repository root
	Line int
}

var todoTag = regexp.MustCompile(`TODO\((L\d+-\d+)([a-z]?)\)`)

// Todos lists the TODOs left in the level's files, in file and line order.
// Learners delete them as they go, so a quest may have none.
func (l *Level) Todos(root string) ([]Todo, error) {
	var todos []Todo
	err := filepath.WalkDir(l.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "build" || d.Name() == "bin" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() == "level.yaml" || d.Name() == l.Notes {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			for _, m := range todoTag.FindAllStringSubmatch(line, -1) {
				todos = append(todos, Todo{Tag: m[1] + m[2], File: rel(root, p), Line: i + 1})
			}
		}
		return nil
	})
	return todos, err
}

// places returns where tag's TODOs are, one entry per file: "File.java:62, 113".
// If none is left, it falls back to the learner's files in the run.
func places(q *Quest, todos []Todo, tag string) []string {
	var at []string
	file := ""
	for _, t := range todos {
		if t.Tag != tag {
			continue
		}
		if t.File == file {
			at[len(at)-1] += fmt.Sprintf(", %d", t.Line)
			continue
		}
		file = t.File
		at = append(at, fmt.Sprintf("%s:%d", t.File, t.Line))
	}
	if len(at) == 0 && q.Run != nil {
		at = q.Run.learnerFiles()
	}
	return at
}

// learnerFiles are the files a run takes from the learner.
func (r *Run) learnerFiles() []string {
	var out []string
	for _, f := range []string{r.Program, r.Script, r.Deployment, r.Upgrade, r.Config} {
		if f != "" {
			out = append(out, strings.TrimPrefix(f, "./"))
		}
	}
	return out
}

// Brief renders a quest for `quest show`: what counts as passing, then what to
// do, in the order of the quest's web page (docs/quests), which holds the
// reading, the pictures, and the commands. full adds those links, the
// prediction's question, the level's SLA, and why each SLO has its target.
func Brief(root string, l *Level, q *Quest, rec *QuestRecord, full bool) (string, error) {
	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	notes, err := noteHeadings(l.NotesPath())
	if err != nil {
		return "", err
	}
	written, err := readNotes(l.NotesPath())
	if err != nil {
		return "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s · %s (%s, %d pts)\n\n%s\n", Icons[q.Type], q.ID, q.Title, q.Type, q.Points, wrap("", "", q.Goal))

	b.WriteString("\n🎯 You pass when\n")
	for _, s := range q.SLOs {
		b.WriteString(wrap("   ", "   ", fmt.Sprintf("%s (%s)", s.Plain(), s)) + "\n")
		if full {
			b.WriteString(wrap("     why: ", "     ", s.Why) + "\n")
		}
	}
	if q.Run.hasTests(root) {
		b.WriteString(wrap("   ", "   ", fmt.Sprintf("%s (%s)", testsSLO.Plain(), testsSLO)) + "\n")
		if full {
			b.WriteString(wrap("     why: ", "     ", testsSLO.Why) + "\n")
		}
	}
	if c := q.Compare; c != nil {
		fmt.Fprintf(&b, "   You played %s\n", c.want(l, q))
	}
	if len(q.Answer) > 0 {
		fmt.Fprintf(&b, "   %s\n", answersNeeded(q))
	}

	b.WriteString("\n👉 Do this\n")
	step := 0
	next := func(format string, a ...any) {
		step++
		fmt.Fprintf(&b, "   %d. %s\n", step, fmt.Sprintf(format, a...))
	}
	// inNotes is a step that writes sections of NOTES.md.
	inNotes := func(do string, headings []string) {
		if len(headings) > 1 {
			next("%s", do)
		}
		for _, h := range headings {
			mark := "⬜"
			if written[h] != "" {
				mark = "✅"
			}
			at := fmt.Sprintf("%s %s  %s:%d", mark, h, rel(root, l.NotesPath()), notes[h].line)
			if len(headings) == 1 {
				next("%s: %s", do, at)
			} else {
				fmt.Fprintf(&b, "      %s\n", at)
			}
			if full && written[h] == "" {
				b.WriteString(wrap("         ", "         ", notes[h].prompt) + "\n")
			}
		}
	}
	at := places(q, todos, q.ID)
	for _, a := range q.acts(len(at) > 0) {
		switch a {
		case actAnswer, actWrite:
			inNotes(string(a), q.Answer)
		case actPredict:
			inNotes(string(a), q.Predict)
		case actRead:
			next("%s %s", a, pageURL(q.ID))
			if full {
				for _, h := range q.Read {
					fmt.Fprintf(&b, "      %s\n         %s\n", h, guideURL(l.Guide, h))
				}
			}
		case actSteps:
			next("%s", a)
			for _, s := range q.Steps {
				b.WriteString(wrap("      "+s.ID+". ", "         ", fmt.Sprintf("%s (%s)", s.Title, strings.Join(s.SLOs, ", "))) + "\n")
				for _, at := range places(q, todos, q.ID+s.ID) {
					b.WriteString(wrap("         ", "         ", at) + "\n")
				}
			}
			alsoUsed(&b, q)
		case actChange, actNew:
			next("%s", a)
			for _, at := range at {
				b.WriteString(wrap("      ", "      ", at) + "\n")
			}
			alsoUsed(&b, q)
		case actCommands:
			next("%s", a)
		case actPlay:
			next("%s: quest check %s", a, q.Compare.Quest)
		case actCheck, actAgain:
			next("%s: quest check %s", a, q.ID)
		case actCompare:
			next("%s with the guide\n      %s", a, guideURL(l.Guide, answersHeading))
		}
	}

	facts := runFacts(q.Run)
	if len(facts) > 0 {
		if len(q.Chaos) > 0 {
			facts = append(facts, "failures while it runs")
		}
		b.WriteString("\n" + wrap("🎮 The run: ", "   ", strings.Join(facts, " · ")) + "\n")
	}
	if full && l.SLA != "" {
		fmt.Fprintf(&b, "\n📜 SLA (the promise this level must keep)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(l.SLA), "\n", "\n   "))
	}
	if rec.HintsUsed > 0 {
		b.WriteString("\n💡 Hints revealed so far\n")
		for i := 0; i < rec.HintsUsed && i < len(q.Hints); i++ {
			fmt.Fprintf(&b, "   %d. %s\n", i+1, strings.TrimSpace(q.Hints[i]))
		}
	}
	if rec.Passed && q.Review != "" {
		fmt.Fprintf(&b, "\n🔍 Review (you passed)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(q.Review), "\n", "\n   "))
	}
	var more []string
	if len(q.Hints) > rec.HintsUsed {
		more = append(more, "Stuck? quest hint "+q.ID)
	}
	if !full && len(q.SLOs) > 0 {
		more = append(more, "Why these targets? quest show "+q.ID+" --full")
	}
	if len(more) > 0 {
		if len(facts) == 0 { // nothing separates this from the last step yet
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "💡 %s\n", strings.Join(more, " · "))
	}
	return b.String(), nil
}

// answersHeading is the guide's section that a quiz is compared with.
const answersHeading = "Why this way? / Other options"

// act is a step under "Do this". Its text is what quest show prints.
type act string

const (
	actAnswer   act = "Answer before you read anything"
	actRead     act = "Read"
	actPredict  act = "Predict"
	actSteps    act = "Change your code, one step at a time"
	actChange   act = "Change your code"
	actNew      act = "Write the whole job; quest builds what is in this new directory"
	actCommands act = "Run the page's commands and watch what happens"
	actPlay     act = "Play the runs to compare"
	actWrite    act = "Write"
	actCheck    act = "Check"
	actAgain    act = "Check again"
	actCompare  act = "Compare"
)

// acts returns what to do in a quest, in order. quest show and the quest's
// page both print this list, each in its own form. code reports whether the
// quest has a place in the learner's files.
func (q *Quest) acts(code bool) []act {
	if q.Type == "quiz" {
		return []act{actAnswer, actCheck, actCompare}
	}
	out := []act{actRead}
	if len(q.Predict) > 0 {
		out = append(out, actPredict)
	}
	switch {
	case len(q.Steps) > 0:
		out = append(out, actSteps)
	case q.Run != nil && q.Run.Blank:
		out = append(out, actNew)
	case code:
		out = append(out, actChange)
	case q.Type == "tutorial":
		out = append(out, actCommands)
	}
	if q.Compare != nil {
		out = append(out, actPlay)
	}
	check := actCheck
	switch {
	case len(q.Answer) == 0:
		return append(out, check)
	case q.Type == "exploration" && q.Run != nil:
		// These notes compare what the run measured. Other notes can be
		// written before the check, which saves a second run.
		return append(out, check, actWrite, actAgain)
	}
	return append(out, actWrite, check)
}

// alsoUsed adds what else the run takes, such as the file of an earlier quest.
func alsoUsed(b *strings.Builder, q *Quest) {
	if q.Run == nil {
		return
	}
	shown := b.String()
	for _, f := range q.Run.learnerFiles() {
		if !strings.Contains(shown, f) {
			fmt.Fprintf(b, "      The run also uses %s\n", f)
		}
	}
}

// hasTests reports whether one of the run's programs has unit tests.
func (r *Run) hasTests(root string) bool {
	if r == nil {
		return false
	}
	for _, p := range []string{r.Program, r.Upgrade} {
		if p == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(root, p, "src", "test")); err == nil {
			return true
		}
	}
	return false
}

func times(n int) string {
	if n == 1 {
		return "once"
	}
	return fmt.Sprintf("%d times", n)
}

// answersNeeded says which NOTES.md sections must be written to pass.
func answersNeeded(q *Quest) string {
	if q.Type == "quiz" {
		return fmt.Sprintf("All %d answers are written in NOTES.md, in your own words", len(q.Answer))
	}
	return "Your " + strings.Join(q.Answer, " and ") + " is written in NOTES.md"
}

// wrap breaks text into lines of at most 100 characters: the first starts with
// first, the others with rest.
func wrap(first, rest, text string) string {
	const width = 100
	line := first
	var b strings.Builder
	for i, w := range strings.Fields(text) {
		switch {
		case i == 0:
		case utf8.RuneCountInString(line)+1+utf8.RuneCountInString(w) > width:
			b.WriteString(line + "\n")
			line = rest
		default:
			line += " "
		}
		line += w
	}
	return b.String() + line
}

// plainSLOs says what an SLI's target means in plain words. {n} is the
// target, {pct} the target as a percentage, {s} a target in milliseconds
// given in seconds.
var plainSLOs = map[string]string{
	"completed":                "The run finishes without an error",
	"missing_results":          "No result is missing",
	"wrong_results":            "Every result is right",
	"duplicate_results":        "No result is written twice",
	"unexpected_results":       "The output holds nothing that does not belong there",
	"missing_columns":          "The results have every column their readers need",
	"result_delay_seconds":     "Every result is out within {n} s of being due",
	"restored_from_checkpoint": "The job went on from its saved state, {n}× or more",
	"started_over":             "The job never begins from nothing again",
	"completed_checkpoints":    "At least {n} checkpoints complete",
	"failed_checkpoints":       "At most {n} checkpoints fail",
	"state_mb":                 "The job's state stays under {n} MB",
	"checkpoint_mb":            "A checkpoint uploads at most {n} MB",
	"checkpoint_seconds":       "Every checkpoint is done within {n} s",
	"restarts":                 "The job restarts {n}× at most",
	"mismatched_rows":          "Every row of the table is exactly right",
	"freshness_seconds":        "The table is at most {n} s behind",
	"finished":                 "The job ends by itself when its work is done",
	"wrong_dead_letters":       "Every record that is not an event is in the dead-letter topic as it came, and nothing else",
	"metric_peak":              "The job reports the metric, and it counts",
	"failed_tests":             "The job's unit tests pass",
	"passed_tests":             "The job has {n} or more unit tests that pass",
}

// Plain says in plain words what the SLO asks for.
func (s SLO) Plain() string {
	return strings.NewReplacer(
		"{n}", number(s.Target),
		"{pct}", percent(s.Target),
		"{s}", strconv.FormatFloat(s.Target/1000, 'g', 4, 64),
	).Replace(plainSLOs[s.SLI])
}

// Advice says what to look at after a check that did not pass: for a quest
// with steps, which are done and where the next one's code is; otherwise why
// each missed SLO matters. Boss fights have no steps on purpose: finding the
// cause is the exercise. It is empty when nothing was measured.
func Advice(root string, l *Level, q *Quest, sli map[string]float64) (string, error) {
	if sli == nil {
		return "", nil
	}
	missed := func(slos []SLO) (out []SLO) {
		for _, s := range slos {
			if v, ok := sli[s.SLI]; !ok || !s.Met(v) {
				out = append(out, s)
			}
		}
		return out
	}
	var b strings.Builder
	if len(q.Steps) == 0 {
		if m := missed(q.graded(sli)); len(m) > 0 {
			b.WriteString("\n🎯 Missed\n")
			for _, s := range m {
				if s.SLI == completedSLO.SLI {
					fmt.Fprintf(&b, "   %s: the run did not finish cleanly; the output above says where\n", s.SLI)
					continue
				}
				fmt.Fprintf(&b, "   %s: %s\n", s.SLI, s.Why)
			}
		}
		return b.String(), nil
	}

	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	// A step whose own SLO holds is only done if the run as a whole is sound:
	// a consumer that reads nothing duplicates nothing either.
	shared := missed(append([]SLO{completedSLO}, q.sharedSLOs()...))
	b.WriteString("\n🪜 Steps\n")
	// Unit tests may need a later step, so they do not cast doubt on a step.
	if v, ok := sli[testsSLO.SLI]; ok && !testsSLO.Met(v) {
		fmt.Fprintf(&b, "   ❌ unit tests: %s\n", testsSLO.measured(sli))
	}
	for _, s := range shared {
		fmt.Fprintf(&b, "   ❌ in every step: %s\n", s.measured(sli))
	}
	for _, st := range q.Steps {
		var own []SLO
		for _, s := range q.SLOs {
			if slices.Contains(st.SLOs, s.SLI) {
				own = append(own, s)
			}
		}
		m := missed(own)
		switch {
		case len(m) > 0:
			fmt.Fprintf(&b, "   ❌ %s. %s\n", st.ID, st.Title)
			for _, s := range m {
				fmt.Fprintf(&b, "      %s\n", s.measured(sli))
			}
			for _, at := range places(q, todos, q.ID+st.ID) {
				fmt.Fprintf(&b, "      ✏️  %s\n", at)
			}
		case len(shared) > 0:
			fmt.Fprintf(&b, "   ❔ %s. %s (not proven until every step's SLOs hold)\n", st.ID, st.Title)
		default:
			fmt.Fprintf(&b, "   ✅ %s. %s\n", st.ID, st.Title)
		}
	}
	return b.String(), nil
}

// Current returns the quest the learner is on: the one they last checked or
// took a hint for, or, once that is passed, the next one not passed yet. It
// is nil when every quest is passed.
func Current(levels []*Level, p *Progress) (*Level, *Quest) {
	last := ""
	for _, e := range p.history() {
		if e.Quest != "" {
			last = e.Quest
		}
	}
	var firstL *Level
	var firstQ *Quest
	after := false
	for _, l := range levels {
		for i := range l.Quests {
			q := &l.Quests[i]
			after = after || q.ID == last
			if p.Record(q.ID).Passed {
				continue
			}
			if after {
				return l, q
			}
			if firstQ == nil {
				firstL, firstQ = l, q
			}
		}
	}
	return firstL, firstQ
}

// sharedSLOs are the SLOs no step claims: they must hold in every step.
func (q *Quest) sharedSLOs() []SLO {
	var out []SLO
	for _, s := range q.SLOs {
		if !slices.ContainsFunc(q.Steps, func(st Step) bool { return slices.Contains(st.SLOs, s.SLI) }) {
			out = append(out, s)
		}
	}
	return out
}

func (s SLO) String() string {
	return fmt.Sprintf("%s %s %s", s.SLI, s.Op, fmtNum(s.Target, s.Unit))
}

func (s SLO) measured(sli map[string]float64) string {
	v, ok := sli[s.SLI]
	if !ok {
		return fmt.Sprintf("%s was not measured, want %s %s", s.SLI, s.Op, fmtNum(s.Target, s.Unit))
	}
	return fmt.Sprintf("%s is %s, want %s %s", s.SLI, fmtNum(v, s.Unit), s.Op, fmtNum(s.Target, s.Unit))
}

// runFacts describes a run's traffic and scale from its definition.
func runFacts(r *Run) []string {
	if r == nil {
		return nil
	}
	var f []string
	switch {
	case r.Kind == "cdc":
		f = append(f, fmt.Sprintf("%s rows, %s changes at %s/s", thousands(int64(r.Players)), thousands(int64(r.Changes)), thousands(int64(r.Rate))))
	case r.Events > 0:
		f = append(f, fmt.Sprintf("%s events at %s/s", thousands(r.Events), thousands(int64(r.Rate))))
	}
	if r.Kind == "backfill" {
		f = append(f, "all of them before your job starts")
	}
	if r.DuplicateRatio > 0 {
		f = append(f, percent(r.DuplicateRatio)+" delivered twice")
	}
	if r.LateRatio > 0 {
		f = append(f, fmt.Sprintf("%s up to %s late", percent(r.LateRatio), time.Duration(r.LateMaxDelayMs)*time.Millisecond))
	}
	if r.HotKeyRatio > 0 {
		f = append(f, percent(r.HotKeyRatio)+" from three players")
	}
	if r.PoisonRatio > 0 {
		f = append(f, percent(r.PoisonRatio)+" poison")
	}
	if r.Service != nil {
		f = append(f, fmt.Sprintf("the profile service takes %s", r.Service.Latency.Duration))
	}
	if r.Topic.Partitions > 0 {
		f = append(f, fmt.Sprintf("%d partitions", r.Topic.Partitions))
	}
	if r.Parallelism > 0 {
		f = append(f, fmt.Sprintf("parallelism %d", r.Parallelism))
	}
	return f
}

// number writes a target: whole ones with thousands separators.
func number(v float64) string {
	if v == float64(int64(v)) {
		return thousands(int64(v))
	}
	return strconv.FormatFloat(v, 'g', 4, 64)
}

// pageURL is the published web page of a quest.
func pageURL(id string) string { return guideSite + "quests/" + id + "/" }

func percent(ratio float64) string { return strconv.FormatFloat(ratio*100, 'g', 4, 64) + "%" }

func thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

var notSlug = regexp.MustCompile(`[^\w\s-]`)
var slugSpace = regexp.MustCompile(`[-\s]+`)

// guideURL is the published page of a guide, at a heading if one is given
// (with the anchor MkDocs makes from it).
func guideURL(guide, heading string) string {
	u := guideSite + strings.TrimSuffix(strings.TrimPrefix(guide, "docs/"), ".md") + "/"
	if heading == "" {
		return u
	}
	slug := strings.ToLower(strings.TrimSpace(notSlug.ReplaceAllString(heading, "")))
	return u + "#" + slugSpace.ReplaceAllString(slug, "-")
}

var anyHeading = regexp.MustCompile(`(?m)^#{2,3} (.+)$`)

// questHeading returns the guide's heading for quest id ("🔵 L4-2 Fix the
// payment topic"), or "" if the guide has nothing beyond the brief.
func questHeading(guide, id string) string {
	named := regexp.MustCompile(`\b` + regexp.QuoteMeta(id) + `\b`)
	for _, m := range anyHeading.FindAllStringSubmatch(guide, -1) {
		if named.MatchString(m[1]) {
			return m[1]
		}
	}
	return ""
}

type noteHeading struct {
	line   int
	prompt string // the section's ">" lines
}

// noteHeadings returns where each section of NOTES.md starts and what it asks.
func noteHeadings(path string) (map[string]noteHeading, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]noteHeading{}
	cur := ""
	for i, line := range strings.Split(string(b), "\n") {
		t := strings.TrimSpace(line)
		if h, ok := strings.CutPrefix(t, "## "); ok {
			cur = strings.TrimSpace(h)
			out[cur] = noteHeading{line: i + 1}
		} else if p, ok := strings.CutPrefix(t, ">"); ok && cur != "" {
			n := out[cur]
			n.prompt = strings.TrimSpace(n.prompt + "\n" + strings.TrimSpace(p))
			out[cur] = n
		}
	}
	return out, nil
}
