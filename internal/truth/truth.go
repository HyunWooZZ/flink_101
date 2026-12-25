// Package truth computes what a correct job writes, from the ledger of what
// the game servers sent. Each function is the answer key of a kind of quest;
// level.yaml names it as `truth:`.
package truth

import (
	"fmt"
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
	"time"

	"flink101/internal/ledger"
	"flink101/internal/referee"
	"flink101/internal/sim"
)

// Input is everything a truth may depend on.
type Input struct {
	Rows []ledger.Row
	// Window is a tumbling window's width, Gap a session's gap, Limit how
	// long a match may take. Grace is how far behind the newest event a
	// result may still be open.
	Window, Gap, Limit, Grace time.Duration
	// Rules are the flagging rules published during the run, oldest first.
	Rules []Rule
	// Upgrades are the tier upgrades published during the run, oldest first.
	Upgrades []Upgrade
	// Registered is when the profiles of the NewPlayers were published, if
	// that was during the run.
	Registered time.Time
	// Deleted says that the profile service answers 404 for deleted accounts.
	Deleted bool
}

// Rule flags purchases of at least MinAmount, from ValidFrom (event time) on.
type Rule struct {
	ID        string    `json:"rule_id"`
	MinAmount int64     `json:"min_amount"`
	ValidFrom time.Time `json:"valid_from"`
}

// Upgrade raises some players to platinum from ValidFrom (event time) on.
type Upgrade struct {
	ValidFrom time.Time
}

// Platinum is the tier upgraded players get.
const Platinum = "platinum"

// Unknown is the tier of players that the profile service does not know.
const Unknown = "unknown"

// Tier is a player's tier in the profile service: bronze, silver, or gold,
// fixed by the player's ID.
func Tier(playerID string) string {
	return []string{"bronze", "silver", "gold"}[hash(playerID)%3]
}

// Upgraded reports whether an Upgrade reaches this player (three in ten do).
func Upgraded(playerID string) bool { return hash(playerID)/7%10 < 3 }

// NewPlayer reports whether a player's profile may be published late (two in
// ten are).
func NewPlayer(playerID string) bool { return hash(playerID)/70%10 < 2 }

// Deleted reports whether the player deleted their account (one in 25 did).
func Deleted(playerID string) bool { return hash(playerID)/700%25 == 0 }

// Fingerprint is an event's part of its player's fingerprint: FNV-1a 64 of
// the event ID, as a Java long. studio.Studio has the same function.
func Fingerprint(eventID string) int64 { return int64(hash(eventID)) }

func hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

// Funcs are the answer keys by the name level.yaml uses.
var Funcs = map[string]func(Input) referee.Truth{
	"player_events":  PlayerEvents,
	"player_totals":  PlayerTotals,
	"player_spend":   PlayerSpend,
	"windows":        Windows,
	"sessions":       Sessions,
	"clean_events":   CleanEvents,
	"abandoned":      Abandoned,
	"receipts":       Receipts,
	"matches":        Matches,
	"flagged":        Flagged,
	"enriched":       Enriched,
	"leaderboard":    Leaderboard,
	"tier_purchases": TierPurchases,
	"player_ledger":  PlayerLedger,
	"badges":         Badges,
}

// events are the rows a correct job counts: no second copies, no poison.
func (in Input) events() []ledger.Row {
	return slices.DeleteFunc(slices.Clone(in.Rows), func(r ledger.Row) bool {
		return r.Kind == ledger.Dup || r.Kind == ledger.Poison
	})
}

// closed is the event time up to which every correct job has seen all it
// will see: Grace before the newest event.
func (in Input) closed(rows []ledger.Row) time.Time {
	var newest time.Time
	for _, r := range rows {
		if r.EventTime.After(newest) {
			newest = r.EventTime
		}
	}
	return newest.Add(-in.Grace)
}

func num(n int64) string { return strconv.FormatInt(n, 10) }

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// PlayerEvents: per player, how many events they sent.
func PlayerEvents(in Input) referee.Truth {
	n, last := map[string]int64{}, map[string]time.Time{}
	for _, r := range in.events() {
		n[r.Key]++
		last[r.Key] = later(last[r.Key], r.SentAt)
	}
	t := referee.Truth{Key: []string{"player_id"}, Want: map[string]referee.Want{}}
	for p, c := range n {
		t.Want[p] = referee.Want{Cols: map[string]string{"events": num(c)}, ReadyAt: last[p]}
	}
	return t
}

// PlayerLedger is PlayerEvents plus the fingerprint of the player's events:
// the sum of theirs, which overflows as Java's does.
func PlayerLedger(in Input) referee.Truth {
	t := PlayerEvents(in)
	sums := map[string]int64{}
	for _, r := range in.events() {
		sums[r.Key] += Fingerprint(r.EventID)
	}
	for p, w := range t.Want {
		w.Cols["fingerprint"] = num(sums[p])
	}
	return t
}

// PlayerTotals is PlayerEvents plus last_seen, the time of the player's
// newest event. Only the upgraded job knows last_seen, so it is optional.
func PlayerTotals(in Input) referee.Truth {
	t := PlayerEvents(in)
	seen := map[string]time.Time{}
	for _, r := range in.events() {
		seen[r.Key] = later(seen[r.Key], r.EventTime)
	}
	for p, w := range t.Want {
		w.Cols["last_seen"] = referee.FormatTime(seen[p])
	}
	t.Optional = map[string]bool{"last_seen": true}
	t.Times = map[string]bool{"last_seen": true}
	return t
}

// PlayerSpend: per player who bought something, purchases and their sum.
func PlayerSpend(in Input) referee.Truth {
	type sum struct {
		n, amount int64
		last      time.Time
	}
	sums := map[string]sum{}
	for _, r := range in.events() {
		if r.EventType != string(sim.Purchase) {
			continue
		}
		s := sums[r.Key]
		s.n++
		s.amount += r.Amount
		s.last = later(s.last, r.SentAt)
		sums[r.Key] = s
	}
	t := referee.Truth{Key: []string{"player_id"}, Want: map[string]referee.Want{}}
	for p, s := range sums {
		t.Want[p] = referee.Want{Cols: map[string]string{"purchases": num(s.n), "spend": num(s.amount)}, ReadyAt: s.last}
	}
	return t
}

// Windows: events per type and tumbling window of event time.
func Windows(in Input) referee.Truth {
	t := referee.Truth{
		Key:   []string{"window_start", "event_type"},
		Want:  map[string]referee.Want{},
		Times: map[string]bool{"window_start": true}, IgnoreOther: true,
	}
	rows := in.events()
	closed := in.closed(rows)
	counts, last := map[string]int64{}, map[string]time.Time{}
	for _, r := range rows {
		start := r.EventTime.UTC().Truncate(in.Window)
		if start.Add(in.Window).After(closed) {
			continue
		}
		k := referee.FormatTime(start) + "|" + r.EventType
		counts[k]++
		last[k] = later(last[k], r.SentAt)
	}
	for k, c := range counts {
		t.Want[k] = referee.Want{Cols: map[string]string{"events": num(c)}, ReadyAt: last[k]}
	}
	return t
}

// Sessions: per player, runs of events with no pause longer than Gap.
func Sessions(in Input) referee.Truth {
	t := referee.Truth{
		Key:   []string{"player_id", "session_start"},
		Want:  map[string]referee.Want{},
		Times: map[string]bool{"session_start": true}, IgnoreOther: true,
	}
	rows := in.events()
	closed := in.closed(rows)
	byPlayer := map[string][]ledger.Row{}
	for _, r := range rows {
		byPlayer[r.Key] = append(byPlayer[r.Key], r)
	}
	for p, evs := range byPlayer {
		sort.Slice(evs, func(i, j int) bool { return evs[i].EventTime.Before(evs[j].EventTime) })
		for i := 0; i < len(evs); {
			j := i + 1
			// Flink merges session windows that touch, so a pause of exactly
			// Gap does not end a session.
			for j < len(evs) && evs[j].EventTime.Sub(evs[j-1].EventTime) <= in.Gap {
				j++
			}
			if end := evs[j-1].EventTime.Add(in.Gap); !end.After(closed) {
				ready := end // nobody can know earlier that it is over
				for _, r := range evs[i:j] {
					ready = later(ready, r.SentAt)
				}
				t.Want[p+"|"+referee.FormatTime(evs[i].EventTime)] = referee.Want{
					Cols: map[string]string{"events": num(int64(j - i))}, ReadyAt: ready,
				}
			}
			i = j
		}
	}
	return t
}

// CleanEvents: every event once, whatever was sent twice.
func CleanEvents(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"event_id"}, Want: map[string]referee.Want{}}
	for _, r := range in.events() {
		t.Want[r.EventID] = referee.Want{Cols: map[string]string{"player_id": r.Key}, ReadyAt: r.SentAt}
	}
	return t
}

// match is one match's start and end; a zero time means there is none.
type match struct {
	player, result string
	start, end     time.Time
	ready          time.Time
}

func (in Input) matches() (map[string]match, time.Time) {
	rows := in.events()
	out := map[string]match{}
	for _, r := range rows {
		if r.MatchID == "" {
			continue
		}
		m := out[r.MatchID]
		m.player = r.Key
		m.ready = later(m.ready, r.SentAt)
		if r.EventType == string(sim.MatchStart) {
			m.start = r.EventTime
		} else {
			m.end, m.result = r.EventTime, r.Result
		}
		out[r.MatchID] = m
	}
	return out, in.closed(rows)
}

// Abandoned: matches that did not end within Limit of their start.
func Abandoned(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"match_id"}, Want: map[string]referee.Want{}, Ignore: map[string]bool{}}
	ms, closed := in.matches()
	for id, m := range ms {
		due := m.start.Add(in.Limit)
		switch {
		case m.start.IsZero(), due.After(closed), m.end.Equal(due):
			t.Ignore[id] = true
		case m.end.IsZero(), m.end.After(due):
			t.Want[id] = referee.Want{Cols: map[string]string{"player_id": m.player}, ReadyAt: due}
		}
	}
	return t
}

// Matches: every match that ended within Limit, with its result.
func Matches(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"match_id"}, Want: map[string]referee.Want{}, Ignore: map[string]bool{}}
	ms, _ := in.matches()
	for id, m := range ms {
		took := m.end.Sub(m.start)
		if m.start.IsZero() || m.end.IsZero() || took >= in.Limit {
			t.Ignore[id] = true
			continue
		}
		t.Want[id] = referee.Want{Cols: map[string]string{
			"player_id": m.player, "result": m.result, "duration_ms": num(took.Milliseconds()),
		}, ReadyAt: m.ready}
	}
	return t
}

// Receipts: one receipt per purchase.
func Receipts(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"event_id"}, Want: map[string]referee.Want{}}
	for _, r := range in.events() {
		if r.EventType == string(sim.Purchase) {
			t.Want[r.EventID] = referee.Want{Cols: map[string]string{"player_id": r.Key, "amount": num(r.Amount)}, ReadyAt: r.SentAt}
		}
	}
	return t
}

// RuleAt is the rule in force at event time at.
func RuleAt(rules []Rule, at time.Time) (Rule, bool) {
	for i := len(rules) - 1; i >= 0; i-- {
		if !rules[i].ValidFrom.After(at) {
			return rules[i], true
		}
	}
	return Rule{}, false
}

// Flagged: purchases that the rule in force when they happened flags.
func Flagged(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"event_id"}, Want: map[string]referee.Want{}}
	for _, r := range in.events() {
		if r.EventType != string(sim.Purchase) {
			continue
		}
		if rule, ok := RuleAt(in.Rules, r.EventTime); ok && r.Amount >= rule.MinAmount {
			t.Want[r.EventID] = referee.Want{Cols: map[string]string{"player_id": r.Key, "rule_id": rule.ID}, ReadyAt: r.SentAt}
		}
	}
	return t
}

// Enriched: every finished match with its player's tier from the service, or
// Unknown if the service knows no such player.
func Enriched(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"event_id"}, Want: map[string]referee.Want{}}
	for _, r := range in.events() {
		if r.EventType == string(sim.MatchEnd) {
			tier := Tier(r.Key)
			if in.Deleted && Deleted(r.Key) {
				tier = Unknown
			}
			t.Want[r.EventID] = referee.Want{Cols: map[string]string{"player_id": r.Key, "tier": tier}, ReadyAt: r.SentAt}
		}
	}
	return t
}

// LeaderboardSize is how many ranks a window's leaderboard has.
const LeaderboardSize = 3

// Leaderboard: per window, the players who spent most; equal sums rank by
// player ID.
func Leaderboard(in Input) referee.Truth {
	t := referee.Truth{
		Key:   []string{"window_start", "place"},
		Want:  map[string]referee.Want{},
		Times: map[string]bool{"window_start": true}, IgnoreOther: true,
	}
	rows := in.events()
	closed := in.closed(rows)
	spend, last := map[time.Time]map[string]int64{}, map[time.Time]time.Time{}
	for _, r := range rows {
		start := r.EventTime.UTC().Truncate(in.Window)
		if r.EventType != string(sim.Purchase) || start.Add(in.Window).After(closed) {
			continue
		}
		if spend[start] == nil {
			spend[start] = map[string]int64{}
		}
		spend[start][r.Key] += r.Amount
		last[start] = later(last[start], r.SentAt)
	}
	for w, sums := range spend {
		players := make([]string, 0, len(sums))
		for p := range sums {
			players = append(players, p)
		}
		sort.Slice(players, func(i, j int) bool {
			if a, b := sums[players[i]], sums[players[j]]; a != b {
				return a > b
			}
			return players[i] < players[j]
		})
		for i, p := range players[:min(LeaderboardSize, len(players))] {
			t.Want[fmt.Sprintf("%s|%d", referee.FormatTime(w), i+1)] = referee.Want{
				Cols: map[string]string{"player_id": p, "spend": num(sums[p])}, ReadyAt: last[w],
			}
		}
	}
	return t
}

// TierPurchases: every purchase with the tier its player had when they made
// it. Purchases newer than Grace may still wait for the watermark.
func TierPurchases(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"event_id"}, Want: map[string]referee.Want{}, Ignore: map[string]bool{}}
	rows := in.events()
	closed := in.closed(rows)
	for _, r := range rows {
		if r.EventType != string(sim.Purchase) {
			continue
		}
		if r.EventTime.After(closed) {
			t.Ignore[r.EventID] = true
			continue
		}
		tier := Tier(r.Key)
		for _, u := range in.Upgrades {
			if Upgraded(r.Key) && !u.ValidFrom.After(r.EventTime) {
				tier = Platinum
			}
		}
		ready := r.SentAt
		if NewPlayer(r.Key) {
			ready = later(ready, in.Registered)
		}
		t.Want[r.EventID] = referee.Want{Cols: map[string]string{"player_id": r.Key, "tier": tier}, ReadyAt: ready}
	}
	return t
}

// BadgeWins is how many matches in a row a badge takes.
const BadgeWins = 3

// Badges: one per BadgeWins matches that a player won in a row, named by the
// last of them. After a badge, or a lost match, the count starts again.
// Matches count in the order in which they ended; those that ended in the
// same millisecond, in the order of their event IDs.
func Badges(in Input) referee.Truth {
	t := referee.Truth{Key: []string{"match_id"}, Want: map[string]referee.Want{}, Ignore: map[string]bool{}}
	rows := in.events()
	closed := in.closed(rows)
	ends := map[string][]ledger.Row{}
	for _, r := range rows {
		if r.EventType == string(sim.MatchEnd) {
			ends[r.Key] = append(ends[r.Key], r)
		}
	}
	for player, evs := range ends {
		sort.Slice(evs, func(i, j int) bool {
			if a, b := evs[i].EventTime.UnixMilli(), evs[j].EventTime.UnixMilli(); a != b {
				return a < b
			}
			return evs[i].EventID < evs[j].EventID
		})
		wins, ready := 0, time.Time{}
		for _, r := range evs {
			if r.Result != "win" {
				wins, ready = 0, time.Time{}
				continue
			}
			wins++
			ready = later(ready, r.SentAt)
			if wins < BadgeWins {
				continue
			}
			if r.EventTime.After(closed) {
				t.Ignore[r.MatchID] = true // no watermark may ever pass it
			} else {
				t.Want[r.MatchID] = referee.Want{Cols: map[string]string{"player_id": player}, ReadyAt: ready}
			}
			wins, ready = 0, time.Time{}
		}
	}
	return t
}

// DeadLetters counts the records that are not events, by the hash of their
// value.
func DeadLetters(rows []ledger.Row) map[uint64]int {
	out := map[uint64]int{}
	for _, r := range rows {
		if r.Kind == ledger.Poison {
			out[r.ValueHash]++
		}
	}
	return out
}
