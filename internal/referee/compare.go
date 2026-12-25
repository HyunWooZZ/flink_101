package referee

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Want is one result a correct job writes.
type Want struct {
	Cols map[string]string
	// ReadyAt is when everything the result depends on had happened and
	// reached Kafka: the delay counts from here.
	ReadyAt time.Time
}

// Truth is what a correct job's output holds, by result key.
type Truth struct {
	// Key names the columns that identify a result, in order. A result's
	// key is their values joined with "|".
	Key  []string
	Want map[string]Want
	// Ignore holds keys that are not graded: a correct job may or may not
	// have them (a window that is still open, a tie at a boundary).
	Ignore map[string]bool
	// IgnoreOther ignores every key that is not in Want.
	IgnoreOther bool
	// Optional columns are compared only where a record has them; at least
	// one record must.
	Optional map[string]bool
	// Times are the columns that hold timestamps, compared as such.
	Times map[string]bool
}

// Mode is how an output topic is read.
type Mode string

const (
	// Upsert: the newest record of a key is its result.
	Upsert Mode = "upsert"
	// Append: every record is a result of its own, wanted exactly once.
	Append Mode = "append"
)

// Report compares an output with its truth.
type Report struct {
	Records    int
	Wanted     int
	Missing    int // wanted keys without a record
	Wrong      int // wanted keys whose result has a wrong column
	Duplicates int // records of a key beyond the first (append only)
	Unexpected int // keys nobody asked for
	Bad        int // records that are not JSON objects with the key columns
	NoColumns  []string
	// Delay is the worst time from a result being due to it being right.
	Delay time.Duration
	Worst string
	// Samples are examples of what is off.
	Samples []string
}

// Right reports whether every wanted result is there and right.
func (r Report) Right() bool { return r.Wanted > 0 && r.Missing == 0 && r.Wrong == 0 }

type seen struct {
	cols  map[string]string
	at    time.Time // since when the result has been as it is now
	count int
}

// Compare grades emits against t.
func Compare(emits []Emit, t Truth, mode Mode) Report {
	rep := Report{Records: len(emits), Wanted: len(t.Want)}
	sample := func(format string, a ...any) {
		if len(rep.Samples) < 6 {
			rep.Samples = append(rep.Samples, fmt.Sprintf(format, a...))
		}
	}

	got := map[string]*seen{}
	missingCols := map[string]bool{}
	optionalSeen := map[string]bool{}
	for _, e := range emits {
		raw := e.Value
		if raw == nil {
			raw = e.Key // an upsert sink's delete carries only the key
		}
		row, err := columns(raw)
		var key string
		if err == nil {
			key, err = keyOf(row, t, missingCols)
		}
		if err != nil {
			rep.Bad++
			sample("bad record: %v", err)
			continue
		}
		if e.Value == nil {
			delete(got, key)
			continue
		}
		for c := range t.Optional {
			if _, ok := row[c]; ok {
				optionalSeen[c] = true
			}
		}
		s := got[key]
		if s == nil {
			got[key] = &seen{cols: row, at: e.SeenAt, count: 1}
			continue
		}
		s.count++
		if mode == Append {
			continue // the first record counts, the rest are duplicates
		}
		if !matches(row, s.cols, t) {
			s.at = e.SeenAt
		}
		s.cols = row
	}

	keys := make([]string, 0, len(t.Want))
	for k := range t.Want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		w := t.Want[k]
		s := got[k]
		if s == nil {
			rep.Missing++
			sample("%s: missing, want %s", k, show(w.Cols))
			continue
		}
		off := ""
		for c, v := range w.Cols {
			g, ok := s.cols[c]
			if !ok {
				if t.Optional[c] {
					continue
				}
				missingCols[c] = true
			}
			if !same(c, g, v, t) {
				off = c
			}
		}
		if off != "" {
			rep.Wrong++
			sample("%s: %s is %s, want %s", k, off, orNone(s.cols[off]), w.Cols[off])
			continue
		}
		if mode == Append && s.count > 1 {
			rep.Duplicates += s.count - 1
			sample("%s: written %d times", k, s.count)
		}
		if d := s.at.Sub(w.ReadyAt); d > rep.Delay {
			rep.Delay, rep.Worst = d, k
		}
	}
	if !t.IgnoreOther {
		extra := []string{}
		for k := range got {
			if _, ok := t.Want[k]; !ok && !t.Ignore[k] {
				extra = append(extra, k)
			}
		}
		sort.Strings(extra)
		rep.Unexpected = len(extra)
		for _, k := range extra {
			sample("%s: nobody asked for this result", k)
		}
	}
	for c := range t.Optional {
		if !optionalSeen[c] {
			missingCols[c] = true
		}
	}
	for c := range missingCols {
		rep.NoColumns = append(rep.NoColumns, c)
	}
	sort.Strings(rep.NoColumns)
	return rep
}

// matches reports whether two versions of a result say the same in the
// columns that are graded.
func matches(a, b map[string]string, t Truth) bool {
	for _, w := range t.Want { // every want has the same columns
		for c := range w.Cols {
			if !same(c, a[c], b[c], t) {
				return false
			}
		}
		return true
	}
	return true
}

func same(col, a, b string, t Truth) bool {
	if a == b {
		return true
	}
	if !t.Times[col] {
		return false
	}
	x, err1 := ParseTime(a)
	y, err2 := ParseTime(b)
	return err1 == nil && err2 == nil && x.Equal(y)
}

func keyOf(row map[string]string, t Truth, missing map[string]bool) (string, error) {
	parts := make([]string, len(t.Key))
	for i, c := range t.Key {
		v, ok := row[c]
		if !ok {
			missing[c] = true
			return "", fmt.Errorf("no %s in %.80s", c, show(row))
		}
		if t.Times[c] {
			ts, err := ParseTime(v)
			if err != nil {
				return "", err
			}
			v = FormatTime(ts)
		}
		parts[i] = v
	}
	return strings.Join(parts, "|"), nil
}

// columns reads a flat JSON object. Numbers keep their digits.
func columns(raw []byte) (map[string]string, error) {
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	var v map[string]any
	if err := d.Decode(&v); err != nil {
		return nil, fmt.Errorf("not a JSON object: %.60q", raw)
	}
	out := make(map[string]string, len(v))
	for k, x := range v {
		switch x := x.(type) {
		case nil:
		case string:
			out[k] = x
		case json.Number:
			out[k] = x.String()
			if _, err := x.Int64(); err == nil {
				break // a float64 would round big ones
			}
			if f, err := x.Float64(); err == nil && f == float64(int64(f)) {
				out[k] = strconv.FormatInt(int64(f), 10)
			}
		case bool:
			out[k] = strconv.FormatBool(x)
		default:
			b, _ := json.Marshal(x)
			out[k] = string(b)
		}
	}
	return out, nil
}

// FormatTime is how truths and keys write a timestamp: UTC, milliseconds.
func FormatTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// ParseTime reads a timestamp as jobs write it: ISO-8601, SQL style, or
// epoch milliseconds.
func ParseTime(s string) (time.Time, error) {
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.UnixMilli(ms).UTC(), nil
	}
	plain := strings.TrimSuffix(strings.Replace(s, "T", " ", 1), "Z")
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04"} {
		if t, err := time.Parse(layout, plain); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("%q is not a timestamp", s)
}

func show(cols map[string]string) string {
	names := make([]string, 0, len(cols))
	for c := range cols {
		names = append(names, c)
	}
	sort.Strings(names)
	for i, c := range names {
		names[i] = c + "=" + cols[c]
	}
	return strings.Join(names, " ")
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}
