package quest

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/jackc/pgx/v5"

	"flink101/internal/flink"
	"flink101/internal/lake"
)

// CDC runs (kind "cdc"): the game backend changes the players table in
// PostgreSQL, and the learner's SQL keeps an Iceberg table in step with it.

const (
	dsn     = "postgres://studio:studio@localhost:30432/studio"
	cdcSlot = "flink_players"
)

var cdcColumns = []string{"level", "coins"}

func (r *Runner) runCDC(ctx context.Context, q *Quest) (bool, map[string]float64, error) {
	run := q.Run
	jar, ok := r.build(ctx, sqlRunner)
	if !ok {
		return false, nil, nil
	}
	board, err := newBoard(run)
	if err != nil {
		return false, nil, err
	}
	p := &play{Runner: r, q: q, run: run, fl: flink.New(flink.URL), board: board, health: newHealth()}
	r.printf("🧹 Cancelling jobs from earlier attempts\n")
	if err := p.fl.CancelAll(ctx); err != nil {
		return false, nil, fmt.Errorf("%w (is the lab up? `make up`)", err)
	}
	if err := r.Cluster.ScaleTaskManagers(ctx, 2); err != nil {
		return false, nil, err
	}
	if err := p.waitTaskManagers(ctx, 2); err != nil {
		return false, nil, err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return false, nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	r.printf("🧹 Resetting the players table (%s rows) and %s\n", thousands(int64(run.Players)), run.Table)
	if err := resetPlayers(ctx, conn, run); err != nil {
		return false, nil, err
	}
	cat, err := lake.Open(ctx)
	if err != nil {
		return false, nil, err
	}
	if err := lake.ResetTable(ctx, cat, run.Table); err != nil {
		return false, nil, err
	}

	defer p.cleanUp(context.WithoutCancel(ctx))
	if ok, err := p.submit(ctx, jar, ""); !ok || err != nil {
		return false, nil, err
	}
	sampleCtx, stopSampling := context.WithCancel(ctx)
	defer stopSampling()
	go p.sample(sampleCtx)

	runCtx, cancel := context.WithTimeout(ctx, run.Timeout.Duration)
	defer cancel()
	r.printf("🎮 The game backend makes %s changes to players at %s/s\n", thousands(int64(run.Changes)), thousands(int64(run.Rate)))
	p.start = time.Now()
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		for _, step := range q.Chaos {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(p.start.Add(step.At.Duration))):
			}
			msg, err := p.chaos(ctx, step)
			if err != nil {
				p.fail("the run's chaos step %s failed: %v", step.Action, err)
			}
			r.printf("💥 t+%s %s\n", time.Since(p.start).Round(time.Second), msg)
		}
	}()
	completed := 1.0
	if err := changePlayers(runCtx, conn, run); err != nil {
		r.printf("⏰ The changes did not finish: %v\n", err)
		completed = 0
	}
	changedAt := time.Now()
	<-chaosDone

	want, err := sourcePlayers(ctx, conn)
	if err != nil {
		return false, nil, err
	}
	r.printf("⏳ Waiting for %s to match players\n", run.Table)
	mismatched, missing := len(want), 0
	var sample []string
	freshness := run.DrainTimeout.Seconds()
	err = waitFor(ctx, run.DrainTimeout.Duration, func() (bool, error) {
		rows, err := lake.Rows(ctx, cat, run.Table, append([]string{"player_id"}, cdcColumns...))
		if err != nil {
			mismatched, sample = len(want), []string{err.Error()}
			missing = 0
			if !errors.Is(err, lake.ErrNoTable) {
				missing = 1
			}
			return false, nil
		}
		missing = 0
		got, twice := map[string]map[string]string{}, 0
		for _, row := range rows {
			if got[row["player_id"]] != nil {
				twice++
			}
			got[row["player_id"]] = row
		}
		mismatched, sample = lake.Diff(want, got, cdcColumns)
		if twice > 0 {
			mismatched += twice
			sample = append([]string{fmt.Sprintf("%d players have more than one row", twice)}, sample...)
		}
		return mismatched == 0, nil
	})
	switch {
	case err == nil:
		freshness = time.Since(changedAt).Seconds()
	case !errors.Is(err, errWaitTimeout):
		return false, nil, err
	}
	stopSampling()

	r.printf("⚖️  Grading: %s against the players table\n\n   players %d · rows that differ %d · caught up after %.1fs\n",
		run.Table, len(want), mismatched, freshness)
	for _, s := range sample {
		r.printf("   e.g. %s\n", s)
	}
	p.mu.Lock()
	restored := p.health.total().restored
	p.mu.Unlock()
	sli := map[string]float64{
		"completed":                completed,
		"mismatched_rows":          float64(mismatched),
		"missing_columns":          float64(missing),
		"freshness_seconds":        freshness,
		"restored_from_checkpoint": float64(restored),
	}
	return r.printSLOs(q, sli), sli, nil
}

func resetPlayers(ctx context.Context, conn *pgx.Conn, run *Run) error {
	// A slot of an earlier attempt goes only once nobody reads from it.
	err := waitFor(ctx, time.Minute, func() (bool, error) {
		_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE NOT active")
		if err != nil {
			return false, nil
		}
		var n int
		err = conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", cdcSlot).Scan(&n)
		return err == nil && n == 0, nil
	})
	if err != nil {
		return fmt.Errorf("replication slot %s is still in use: %w", cdcSlot, err)
	}
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS players",
		`CREATE TABLE players (player_id text PRIMARY KEY, level int NOT NULL, coins bigint NOT NULL)`,
		"ALTER TABLE players REPLICA IDENTITY FULL",
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	_, err = conn.Exec(ctx, `INSERT INTO players SELECT 'p' || lpad(i::text, 7, '0'), 1, 0 FROM generate_series(0, $1::int - 1) i`, run.Players)
	return err
}

// changePlayers updates, inserts, and deletes players at the run's rate.
func changePlayers(ctx context.Context, conn *pgx.Conn, run *Run) error {
	rng := rand.New(rand.NewSource(run.Seed))
	next := run.Players
	tick := time.NewTicker(time.Duration(float64(time.Second) / run.Rate))
	defer tick.Stop()
	for i := 0; i < run.Changes; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		id := fmt.Sprintf("p%07d", rng.Intn(next))
		var err error
		switch n := rng.Intn(100); {
		case n < 10:
			id = fmt.Sprintf("p%07d", next)
			next++
			_, err = conn.Exec(ctx, "INSERT INTO players VALUES ($1, 1, 0)", id)
		case n < 15:
			_, err = conn.Exec(ctx, "DELETE FROM players WHERE player_id = $1", id)
		default:
			_, err = conn.Exec(ctx, "UPDATE players SET level = level + 1, coins = coins + $2 WHERE player_id = $1", id, 10+rng.Intn(90))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func sourcePlayers(ctx context.Context, conn *pgx.Conn) (map[string]map[string]string, error) {
	rows, err := conn.Query(ctx, "SELECT player_id, level::text, coins::text FROM players")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]string{}
	for rows.Next() {
		var id, level, coins string
		if err := rows.Scan(&id, &level, &coins); err != nil {
			return nil, err
		}
		out[id] = map[string]string{"level": level, "coins": coins}
	}
	return out, rows.Err()
}
