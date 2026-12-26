package referee

import (
	"testing"
	"time"
)

func emit(v string, at int) Emit {
	return Emit{Value: []byte(v), SeenAt: time.Unix(int64(at), 0)}
}

func want(ready int, cols map[string]string) Want {
	return Want{Cols: cols, ReadyAt: time.Unix(int64(ready), 0)}
}

func TestCompareUpsert(t *testing.T) {
	truth := Truth{Key: []string{"player_id"}, Want: map[string]Want{
		"p1": want(10, map[string]string{"events": "3"}),
		"p2": want(10, map[string]string{"events": "1"}),
		"p3": want(10, map[string]string{"events": "5"}),
	}, Ignore: map[string]bool{"p8": true}}
	rep := Compare([]Emit{
		emit(`{"player_id":"p1","events":2}`, 9),
		emit(`{"player_id":"p1","events":3}`, 12),
		emit(`{"player_id":"p1","events":3}`, 30), // said again: right since 12
		emit(`{"player_id":"p2","events":2}`, 11),
		emit(`{"player_id":"p8","events":2}`, 11),
		emit(`{"player_id":"p9","events":2}`, 11),
		emit(`nonsense`, 11),
	}, truth, Upsert)
	if rep.Missing != 1 || rep.Wrong != 1 || rep.Unexpected != 1 || rep.Bad != 1 || rep.Duplicates != 0 {
		t.Errorf("got %+v", rep)
	}
	if rep.Delay != 2*time.Second || rep.Worst != "p1" {
		t.Errorf("delay %s of %s, want 2s of p1", rep.Delay, rep.Worst)
	}
}

func TestCompareAppend(t *testing.T) {
	truth := Truth{Key: []string{"event_id"}, Want: map[string]Want{
		"a": want(1, map[string]string{"amount": "1200"}),
		"b": want(1, map[string]string{"amount": "9900"}),
	}}
	rep := Compare([]Emit{
		emit(`{"event_id":"a","amount":1200}`, 2),
		emit(`{"event_id":"a","amount":1200}`, 9),
		emit(`{"event_id":"b","amount":9900.0}`, 3),
	}, truth, Append)
	if !rep.Right() || rep.Duplicates != 1 || rep.Delay != 2*time.Second {
		t.Errorf("got %+v", rep)
	}
}

func TestCompareTimesAndOptional(t *testing.T) {
	truth := Truth{
		Key: []string{"window_start"}, Times: map[string]bool{"window_start": true},
		Optional: map[string]bool{"last_seen": true},
		Want: map[string]Want{
			"2026-12-25T01:00:00.000Z": want(1, map[string]string{"events": "1", "last_seen": "x"}),
			"2026-12-25T01:00:10.000Z": want(1, map[string]string{"events": "1", "last_seen": "y"}),
		},
	}
	emits := []Emit{
		emit(`{"window_start":"2026-12-25 01:00:00","events":1}`, 1),
		emit(`{"window_start":1798160410000,"events":1}`, 1),
	}
	if rep := Compare(emits, truth, Upsert); !rep.Right() || len(rep.NoColumns) != 1 {
		t.Errorf("nobody wrote last_seen: got %+v", rep)
	}
	emits = append(emits, emit(`{"window_start":"2026-12-25T01:00:10Z","events":1,"last_seen":"z"}`, 2))
	if rep := Compare(emits, truth, Upsert); rep.Wrong != 1 || len(rep.NoColumns) != 0 {
		t.Errorf("a wrong optional column: got %+v", rep)
	}
}

func TestCompareDelete(t *testing.T) {
	truth := Truth{Key: []string{"k"}, Want: map[string]Want{"a": want(1, map[string]string{"n": "1"})}}
	rep := Compare([]Emit{
		emit(`{"k":"a","n":1}`, 1), emit(`{"k":"b","n":1}`, 1),
		{Key: []byte(`{"k":"b"}`), SeenAt: time.Unix(2, 0)},
	}, truth, Upsert)
	if !rep.Right() || rep.Unexpected != 0 {
		t.Errorf("a deleted key is gone: got %+v", rep)
	}
}

// TestColumnsKeepBigNumbers: a float64 has no room for every Java long.
func TestColumnsKeepBigNumbers(t *testing.T) {
	got, err := columns([]byte(`{"fingerprint":-2358108022140746495,"events":3.0}`))
	if err != nil || got["fingerprint"] != "-2358108022140746495" || got["events"] != "3" {
		t.Errorf("got %v, %v", got, err)
	}
}
