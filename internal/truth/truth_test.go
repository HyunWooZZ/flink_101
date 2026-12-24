package truth

import (
	"testing"
	"time"

	"flink101/internal/ledger"
	"flink101/internal/referee"
)

var t0 = time.Date(2026, 12, 25, 1, 0, 0, 0, time.UTC)

func at(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }

func ev(id, player, typ string, s float64) ledger.Row {
	return ledger.Row{EventID: id, Key: player, EventType: typ, EventTime: at(s), SentAt: at(s), Kind: ledger.Normal}
}

func with(r ledger.Row, f func(*ledger.Row)) ledger.Row { f(&r); return r }

func TestWindows(t *testing.T) {
	in := Input{Window: 10 * time.Second, Grace: 5 * time.Second, Rows: []ledger.Row{
		ev("1", "p1", "login", 1), ev("2", "p2", "login", 9.9),
		with(ev("2", "p2", "login", 9.9), func(r *ledger.Row) { r.Kind = ledger.Dup }),
		with(ev("3", "p3", "login", 5), func(r *ledger.Row) { r.SentAt = at(12) }),
		ev("4", "p1", "login", 11), ev("5", "p1", "logout", 16),
	}}
	got := Windows(in)
	w := got.Want[referee.FormatTime(t0)+"|login"]
	if len(got.Want) != 1 || w.Cols["events"] != "3" || !w.ReadyAt.Equal(at(12)) {
		t.Errorf("got %+v", got.Want)
	}
}

func TestSessions(t *testing.T) {
	in := Input{Gap: 10 * time.Second, Rows: []ledger.Row{
		ev("1", "p1", "login", 0), ev("2", "p1", "logout", 10), // exactly the gap: the same session
		ev("3", "p1", "login", 20.5), // a new one, still open at the end
		ev("4", "p2", "login", 25),
	}}
	got := Sessions(in)
	w, ok := got.Want["p1|"+referee.FormatTime(t0)]
	if len(got.Want) != 1 || !ok || w.Cols["events"] != "2" || !w.ReadyAt.Equal(at(20)) {
		t.Errorf("got %+v", got.Want)
	}
}

func matchRow(id, player, typ, m, result string, s float64) ledger.Row {
	return with(ev(id, player, typ, s), func(r *ledger.Row) { r.MatchID, r.Result = m, result })
}

func TestMatchesAndAbandoned(t *testing.T) {
	in := Input{Limit: 20 * time.Second, Rows: []ledger.Row{
		matchRow("1", "p1", "match_start", "m1", "", 0), matchRow("2", "p1", "match_end", "m1", "win", 5),
		matchRow("3", "p2", "match_start", "m2", "", 1), matchRow("4", "p2", "match_end", "m2", "lose", 30),
		matchRow("5", "p3", "match_start", "m3", "", 2),
		matchRow("6", "p4", "match_start", "m4", "", 25), // may still end in time
	}}
	m := Matches(in)
	if len(m.Want) != 1 || m.Want["m1"].Cols["duration_ms"] != "5000" || m.Want["m1"].Cols["result"] != "win" {
		t.Errorf("matches: %+v", m.Want)
	}
	a := Abandoned(in)
	if len(a.Want) != 2 || a.Want["m2"].Cols["player_id"] != "p2" || a.Want["m3"].Cols["player_id"] != "p3" || !a.Ignore["m4"] {
		t.Errorf("abandoned: %+v ignore %v", a.Want, a.Ignore)
	}
}

func buy(id, player string, amount int64, s float64) ledger.Row {
	return with(ev(id, player, "purchase", s), func(r *ledger.Row) { r.Amount = amount })
}

func TestFlaggedUsesTheRuleOfTheTime(t *testing.T) {
	in := Input{
		Rules: []Rule{{ID: "r1", MinAmount: 10000}, {ID: "r2", MinAmount: 5000, ValidFrom: at(30)}},
		Rows:  []ledger.Row{buy("1", "p1", 11000, 1), buy("2", "p1", 5900, 29), buy("3", "p1", 5900, 30)},
	}
	got := Flagged(in)
	if len(got.Want) != 2 || got.Want["1"].Cols["rule_id"] != "r1" || got.Want["3"].Cols["rule_id"] != "r2" {
		t.Errorf("got %+v", got.Want)
	}
}

func TestLeaderboardBreaksTies(t *testing.T) {
	in := Input{Window: 10 * time.Second, Rows: []ledger.Row{
		buy("1", "p3", 100, 1), buy("2", "p1", 100, 2), buy("3", "p2", 300, 3), buy("4", "p4", 50, 4), buy("5", "p9", 1, 12),
	}}
	got := Leaderboard(in)
	w := referee.FormatTime(t0)
	if len(got.Want) != 3 || got.Want[w+"|1"].Cols["player_id"] != "p2" || got.Want[w+"|2"].Cols["player_id"] != "p1" || got.Want[w+"|3"].Cols["player_id"] != "p3" {
		t.Errorf("got %+v", got.Want)
	}
}

func TestTierPurchases(t *testing.T) {
	up := ""
	for _, p := range []string{"p0000001", "p0000002", "p0000003", "p0000004", "p0000005", "p0000006", "p0000007", "p0000008", "p0000009"} {
		if Upgraded(p) {
			up = p
		}
	}
	if up == "" {
		t.Fatal("none of nine players is upgraded")
	}
	got := TierPurchases(Input{Upgrades: []Upgrade{{ValidFrom: at(10)}}, Rows: []ledger.Row{buy("1", up, 1, 9), buy("2", up, 1, 10)}})
	if got.Want["1"].Cols["tier"] != Tier(up) || got.Want["2"].Cols["tier"] != Platinum {
		t.Errorf("got %+v", got.Want)
	}
}
