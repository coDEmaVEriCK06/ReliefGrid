package coordinator_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ParthMalhotra07/ReliefGrid/internal/coordinator"
	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing/pooltest"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// A coordinator given no client keeps its connections to a storage node
// between bursts of calls.
func TestDefaultClientReusesStorageConnections(t *testing.T) {
	// The longest budget New accepts, so a slow machine does not cut a round.
	h := newHarness(t, func(c *coordinator.Config) { c.Budget, c.AttemptTimeout = 4*time.Second, 4*time.Second })
	leader := h.nodes[0][0]
	srv := pooltest.NewServer(t, nil, http.HandlerFunc(leader.serve))
	leader.srv.Close()
	leader.srv = srv.Server
	h.ready()
	key, _ := keyOn(t, h.rg, 0, "kv:", "pool")
	srv.ExpectReuse(t, func() error {
		if rec := h.do(call{method: http.MethodGet, path: "/internal/data/" + key}); rec.Code != http.StatusOK {
			return fmt.Errorf("%d %s", rec.Code, rec.Body.String())
		}
		return nil
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A client the caller supplies is used as it is.
func TestSuppliedClientIsUsedUnchanged(t *testing.T) {
	var mu sync.Mutex
	used := 0
	client := &http.Client{Timeout: 3 * time.Second, Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		used++
		mu.Unlock()
		return http.DefaultTransport.RoundTrip(r)
	})}
	h := newHarness(t, func(c *coordinator.Config) { c.Client = client })
	h.ready()
	key, _ := keyOn(t, h.rg, 0, "kv:", "supplied")
	if rec := h.do(call{method: http.MethodGet, path: "/internal/data/" + key}); rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	if _, same := client.Transport.(roundTripper); !same || client.Timeout != 3*time.Second || used != 1 {
		t.Errorf("transport %T, timeout %s, used %d times; want the supplied client, unchanged, used once", client.Transport, client.Timeout, used)
	}
}

// A pooled connection can die under a mutation: the node answers one call,
// then on the same connection reads the whole mutation and closes without
// answering. The mutation may have been proposed, so only a committed result
// from a later attempt settles it; refusals that proposed nothing do not
// (CONTRIBUTING.md, Invariants, 5). Every attempt sends the same bytes.
func TestMutationOnADyingPooledConnection(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool // another member returns a committed result
	}{
		{"another member commits it", true},
		{"every other attempt is NO_LEADER", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, func(c *coordinator.Config) { c.Budget = 400 * time.Millisecond })
			h.ready()
			members := h.nodes[0]
			refuse := failWith(http.StatusServiceUnavailable, internalapi.NOLEADER, false)

			var mu sync.Mutex
			var conns []string // RemoteAddr of each call the dying node got
			members[0].setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
				mu.Lock()
				conns = append(conns, r.RemoteAddr)
				n := len(conns)
				mu.Unlock()
				switch n {
				case 1:
					writeJSON(w, http.StatusOK, map[string]string{"served": "first call"})
				case 2:
					dropConnection(w, r, body) // serve has read the body in full
				default:
					refuse(w, r, body)
				}
			})
			committed := store.Result{Outcome: store.OutcomeOK, OperationID: "op-dying", Key: "k", Version: 3, Shard: 0, AppliedIndex: 9}
			for _, n := range members[1:] {
				n.setHandler(refuse)
			}
			if tc.committed {
				members[1].setHandler(func(w http.ResponseWriter, _ *http.Request, _ []byte) {
					writeJSON(w, http.StatusOK, internalapi.MutationResponse{RingVersion: 1, Result: committed})
				})
			}

			key, _ := keyOn(t, h.rg, 0, "kv:", "dying")
			if rec := h.do(call{method: http.MethodGet, path: "/internal/data/" + key}); rec.Code != http.StatusOK {
				t.Fatalf("first call: %d %s", rec.Code, rec.Body.String())
			}
			rec := h.do(call{method: http.MethodPut, path: "/internal/data/" + key,
				body: map[string]any{"ringVersion": h.rg.Version(), "operationId": "op-dying", "at": t0, "value": 1}})

			mu.Lock()
			got := append([]string(nil), conns...)
			mu.Unlock()
			if len(got) < 2 || got[0] != got[1] {
				t.Fatalf("the dying node was called on %v; want the mutation on the first call's connection", got)
			}
			if tc.committed {
				if got := decodeJSON[internalapi.MutationResponse](t, rec); rec.Code != http.StatusOK || got.Result.OperationID != committed.OperationID || got.Result.Version != committed.Version {
					t.Errorf("got %d %s, want the committed result", rec.Code, rec.Body.String())
				}
			} else if e := expectError(t, rec, http.StatusServiceUnavailable, internalapi.OUTCOMEUNKNOWN); !e.OutcomeUnknown || !e.Retryable {
				t.Errorf("error = %+v, want outcomeUnknown and retryable", e)
			}

			var bodies [][]byte
			for _, n := range members {
				for _, s := range n.requests() {
					if s.method == http.MethodPut {
						bodies = append(bodies, s.body)
					}
				}
			}
			if len(bodies) < 2 {
				t.Fatalf("%d attempts, want the lost one and at least one more", len(bodies))
			}
			for _, b := range bodies {
				var cmd struct{ OperationID string }
				if err := json.Unmarshal(b, &cmd); err != nil || cmd.OperationID != "op-dying" || !bytes.Equal(b, bodies[0]) {
					t.Errorf("attempt sent %q, want %q every time", b, strings.TrimSpace(string(bodies[0])))
				}
			}
		})
	}
}
