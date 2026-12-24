// Package referee compares what a job wrote with what it should have written.
package referee

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Emit is one record of an output topic, with when quest could first read it.
// For a transactional sink that is after the commit, which is what readers
// downstream experience; the record's own timestamp would hide the wait.
type Emit struct {
	Key, Value []byte
	Partition  int32
	Offset     int64
	SeenAt     time.Time
}

// Watcher reads an output topic (committed data only) while a run goes on.
type Watcher struct {
	cl    *kgo.Client
	done  chan struct{}
	mu    sync.Mutex
	emits []Emit
}

// Watch starts reading topic from its beginning.
func Watch(ctx context.Context, brokers []string, topic string) (*Watcher, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(200*time.Millisecond),
		kgo.MetadataMinAge(time.Second),
		kgo.MetadataMaxAge(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("watch %s: %w", topic, err)
	}
	w := &Watcher{cl: cl, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for {
			fs := cl.PollFetches(ctx)
			if fs.IsClientClosed() || ctx.Err() != nil {
				return
			}
			now := time.Now()
			w.mu.Lock()
			fs.EachRecord(func(r *kgo.Record) {
				w.emits = append(w.emits, Emit{Key: r.Key, Value: r.Value, Partition: r.Partition, Offset: r.Offset, SeenAt: now})
			})
			w.mu.Unlock()
		}
	}()
	return w, nil
}

// Emits returns what was read so far, in reading order.
func (w *Watcher) Emits() []Emit {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.emits[:len(w.emits):len(w.emits)]
}

// Close stops reading.
func (w *Watcher) Close() {
	w.cl.Close()
	<-w.done
}
