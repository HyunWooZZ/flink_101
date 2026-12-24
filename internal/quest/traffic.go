package quest

import (
	"context"
	"fmt"

	"flink101/internal/chaos"
	"flink101/internal/gen"
	"flink101/internal/ledger"
	"flink101/internal/sim"
	"flink101/internal/sink"
)

// newBoard holds the game servers' dials for one run; chaos steps turn them.
func newBoard(run *Run) (*chaos.Board, error) {
	return chaos.NewBoard(chaos.Dials{
		Rate:           run.Rate,
		SchemaVersion:  1,
		DuplicateRatio: run.DuplicateRatio,
		PoisonRatio:    run.PoisonRatio,
		LateRatio:      run.LateRatio,
		LateMaxDelayMs: run.LateMaxDelayMs,
		HotKeyRatio:    run.HotKeyRatio,
		Partitions:     int(run.Topic.Partitions),
	})
}

// world is the size of the run's game: players, on eight servers.
func (r *Run) world() int {
	if r.Players > 0 {
		return r.Players
	}
	return 10000
}

// produceTraffic plays the game servers: it writes events to the topic
// reliably and records every acknowledged one in the ledger.
func produceTraffic(ctx context.Context, brokers []string, run *Run, board *chaos.Board, ledgerPath string) error {
	k, err := sink.NewKafka(brokers, run.Topic.Name)
	if err != nil {
		return err
	}
	lw, err := ledger.Open(ledgerPath)
	if err != nil {
		k.Close()
		return err
	}
	g := gen.New(sim.NewWorld(run.Seed, run.world(), 8), board, k, lw)
	g.Run(ctx, run.Events)
	cerr := k.Close() // waits for every ack, so the ledger is complete
	if err := lw.Close(); err != nil {
		return err
	}
	st := g.Stats.View()
	if st.Failed > 0 {
		return fmt.Errorf("the game servers failed to write %d events", st.Failed)
	}
	if st.Generated < run.Events {
		return fmt.Errorf("only %d of %d events were sent in time", st.Generated, run.Events)
	}
	return cerr
}
