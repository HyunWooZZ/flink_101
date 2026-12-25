// Package profiles is Partition Studio's player profile service, as a job
// sees it: an HTTP API that takes its time and sometimes fails. quest runs
// it on this machine; pods reach it through the node's address.
package profiles

import (
	"context"
	"encoding/json"
	"math/rand"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"flink101/internal/truth"
)

// Addr is where the service listens.
const Addr = "0.0.0.0:18080"

// Behavior is how the service answers right now.
type Behavior struct {
	Latency    time.Duration
	ErrorRatio float64 // share of requests answered with HTTP 503
	Deleted    bool    // deleted accounts are answered with HTTP 404
}

// Service answers GET /players/<id> with the player's tier.
type Service struct {
	Calls, Errors atomic.Int64
	Peak          atomic.Int64 // most requests in flight at once
	inFlight      atomic.Int64
	mu            sync.RWMutex
	behavior      Behavior
	srv           *http.Server
}

// Start serves on addr until Close.
func Start(addr string, b Behavior) (*Service, error) {
	s := &Service{behavior: b}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.srv = &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	go s.srv.Serve(l)
	return s, nil
}

// Set changes how the service answers from now on.
func (s *Service) Set(b Behavior) {
	s.mu.Lock()
	s.behavior = b
	s.mu.Unlock()
}

// Close stops the service.
func (s *Service) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if s.srv.Shutdown(ctx) != nil {
		s.srv.Close()
	}
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, ok := strings.CutPrefix(r.URL.Path, "/players/")
	if !ok || id == "" {
		http.NotFound(w, r)
		return
	}
	s.Calls.Add(1)
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for p := s.Peak.Load(); n > p && !s.Peak.CompareAndSwap(p, n); p = s.Peak.Load() {
	}
	s.mu.RLock()
	b := s.behavior
	s.mu.RUnlock()
	select {
	case <-time.After(b.Latency):
	case <-r.Context().Done():
		return
	}
	if rand.Float64() < b.ErrorRatio {
		s.Errors.Add(1)
		http.Error(w, "try again later", http.StatusServiceUnavailable)
		return
	}
	if b.Deleted && truth.Deleted(id) {
		http.Error(w, "no such player", http.StatusNotFound)
		return
	}
	w.Header().Set("content-type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"player_id": id, "tier": truth.Tier(id)})
}
