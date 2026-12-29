// Package pooltest checks that an HTTP client keeps its connections between
// bursts of concurrent calls. Only tests import it.
package pooltest

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

// Size and Rounds are the bursts the connection tests use: more calls at once
// than http.DefaultTransport keeps idle per host, and well under the pool's
// bound.
const (
	Size   = 16
	Rounds = 5
)

// Server counts the connections opened to it and answers a held request only
// once Size of them have arrived, so a round needs exactly Size connections
// at once, however the calls are scheduled.
type Server struct {
	*httptest.Server
	opened atomic.Int64

	mu      sync.Mutex
	waiting int
	release chan struct{}
}

// NewServer serves h, holding the requests that held selects (nil: all).
func NewServer(t testing.TB, held func(*http.Request) bool, h http.Handler) *Server {
	t.Helper()
	s := &Server{release: make(chan struct{})}
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if held == nil || held(r) {
			s.hold(r)
		}
		h.ServeHTTP(w, r)
	}))
	s.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			s.opened.Add(1)
		}
	}
	s.Start()
	t.Cleanup(s.Close)
	return s
}

func (s *Server) hold(r *http.Request) {
	s.mu.Lock()
	release := s.release
	if s.waiting++; s.waiting == Size {
		s.waiting, s.release = 0, make(chan struct{})
		close(release)
	}
	s.mu.Unlock()
	select {
	case <-release:
	case <-r.Context().Done(): // the caller gave up, so the round has failed
	}
}

// Run makes Size calls at once, Rounds times, and returns the total number of
// connections opened by the end of each round. Every call must
// make one held request.
func (s *Server) Run(t testing.TB, call func() error) []int64 {
	t.Helper()
	var opened []int64
	for round := range Rounds {
		errs := make([]error, Size)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() { errs[i] = call() })
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				t.Fatalf("round %d: %v", round+1, err)
			}
		}
		opened = append(opened, s.opened.Load())
	}
	return opened
}

// ExpectReuse runs the rounds and fails unless the first needed Size
// connections and the later ones opened none.
func (s *Server) ExpectReuse(t testing.TB, call func() error) {
	t.Helper()
	for round, total := range s.Run(t, call) {
		if total != Size {
			t.Fatalf("%d connections opened by the end of round %d, want %d opened in round 1 and none after", total, round+1, Size)
		}
	}
}
