package routing_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing"
)

const incarnation = "00000000-0000-4000-8000-000000000001"

// received is one request a node got.
type received struct {
	method, uri string
	header      http.Header
	body        []byte
}

// node is a storage replica that answers as pod of shard.
type node struct {
	target routing.Target
	mu     sync.Mutex
	reqs   []received
}

func newNode(t *testing.T, pod string, shard int, answer http.HandlerFunc) *node {
	t.Helper()
	n := &node{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n.mu.Lock()
		n.reqs = append(n.reqs, received{r.Method, r.RequestURI, r.Header.Clone(), body})
		n.mu.Unlock()
		w.Header().Set(internalapi.HeaderServerID, pod+"/"+incarnation)
		w.Header().Set(internalapi.HeaderShard, strconv.Itoa(shard))
		answer(w, r)
	}))
	t.Cleanup(srv.Close)
	n.target = routing.Target{Addr: strings.TrimPrefix(srv.URL, "http://"), ServerID: pod + "/" + incarnation, Pod: pod}
	return n
}

func (n *node) requests() []received {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.reqs)
}

func answerWith(status int, v any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
}

// fakeTable offers members in order and resolves a hint by pod name.
type fakeTable struct {
	members []routing.Target
	hinted  map[string]routing.Target
	down    string // AllDown's detail; "" means some member is not DOWN
	learned []internalapi.LeaderHint
	noMore  func() // if set, called when Pick has no untried member left
}

func (f *fakeTable) Pick(_ int, tried map[string]bool) routing.Target {
	for _, m := range f.members {
		if !tried[m.Addr] {
			return m
		}
	}
	if f.noMore != nil {
		f.noMore()
	}
	return routing.Target{}
}

func (f *fakeTable) Hint(_ int, h internalapi.LeaderHint) routing.Target {
	f.learned = append(f.learned, h)
	return f.hinted[h.NodeId]
}

func (f *fakeTable) AllDown(int) (bool, string) { return f.down != "", f.down }

type ended struct {
	shard    int
	outcome  string
	attempts int
}

type fakeObserver struct {
	ended []ended
	hints []int
}

func (f *fakeObserver) ForwardEnded(shard int, outcome string, attempts int) {
	f.ended = append(f.ended, ended{shard, outcome, attempts})
}
func (f *fakeObserver) HintFollowed(shard int) { f.hints = append(f.hints, shard) }

func newRouter(t *testing.T, table *fakeTable) (*routing.Router, *fakeObserver) {
	t.Helper()
	rg, err := ring.Load("../../contracts/ring.yaml")
	if err != nil {
		t.Fatal(err)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	obs := &fakeObserver{}
	r, err := routing.New(routing.Config{Ring: rg, Table: table, Observer: obs, Client: &http.Client{Transport: tr},
		Budget: 4 * time.Second, AttemptTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return r, obs
}

// write is a mutation with no inbound *http.Request behind it: no headers.
func write() routing.Request {
	return routing.Request{Method: http.MethodPut, Path: "/internal/data/kv:a%2Fb", RawQuery: "x=1&y=%20",
		Body: []byte(`{"operationId":"op-1"}`), Mutation: true}
}

// A NOT_LEADER hint goes to the table, and the target the table returns is
// tried next with the same bytes.
func TestForwardFollowsAHint(t *testing.T) {
	leader := newNode(t, "storage-0-1", 0, answerWith(http.StatusOK, map[string]string{"served": "leader"}))
	term := uint64(7)
	hint := internalapi.LeaderHint{NodeId: leader.target.Pod, Address: "stale:1", Term: &term}
	follower := newNode(t, "storage-0-0", 0, answerWith(http.StatusServiceUnavailable,
		internalapi.Error{Code: internalapi.NOTLEADER, Retryable: true, LeaderHint: &hint}))
	// The leader is reachable only through the hint: Pick never offers it.
	table := &fakeTable{members: []routing.Target{follower.target}, hinted: map[string]routing.Target{leader.target.Pod: leader.target}}
	r, obs := newRouter(t, table)

	ans, unknown, why := r.Forward(t.Context(), 0, write())
	if ans == nil || ans.Status != http.StatusOK || !strings.Contains(string(ans.Body), "leader") || unknown {
		t.Fatalf("Forward = %+v, unknown %v, %q; want the hinted leader's 200", ans, unknown, why)
	}
	if len(table.learned) != 1 || table.learned[0].NodeId != hint.NodeId || table.learned[0].Term == nil || *table.learned[0].Term != term {
		t.Errorf("table learned %+v, want the hint once", table.learned)
	}
	if !slices.Equal(obs.hints, []int{0}) || !slices.Equal(obs.ended, []ended{{0, routing.OutcomeAnswered, 2}}) {
		t.Errorf("observer saw hints %v and ends %v; want one hint and answered after 2 attempts", obs.hints, obs.ended)
	}
	f, l := follower.requests(), leader.requests()
	if len(f) != 1 || len(l) != 1 {
		t.Fatalf("follower got %d requests, leader %d; want 1 and 1", len(f), len(l))
	}
	for _, got := range []received{f[0], l[0]} {
		if got.method != http.MethodPut || got.uri != "/internal/data/kv:a%2Fb?x=1&y=%20" || !bytes.Equal(got.body, write().Body) {
			t.Errorf("node received %s %s %q, want the request unchanged", got.method, got.uri, got.body)
		}
	}
}

// An answer from a node of another shard is discarded, not returned, and the
// next member is tried; it cannot have proposed anything in this shard.
func TestForwardDiscardsAnotherShardsAnswer(t *testing.T) {
	stranger := newNode(t, "storage-0-0", 1, answerWith(http.StatusOK, map[string]string{"served": "stranger"}))
	member := newNode(t, "storage-0-1", 0, answerWith(http.StatusOK, map[string]string{"served": "member"}))

	r, obs := newRouter(t, &fakeTable{members: []routing.Target{stranger.target, member.target}})
	ans, unknown, why := r.Forward(t.Context(), 0, write())
	if ans == nil || !strings.Contains(string(ans.Body), "member") || unknown {
		t.Fatalf("Forward = %+v, unknown %v, %q; want the real member's answer", ans, unknown, why)
	}
	if !slices.Equal(obs.ended, []ended{{0, routing.OutcomeAnswered, 2}}) {
		t.Errorf("observer saw %v, want answered after 2 attempts", obs.ended)
	}

	r, obs = newRouter(t, &fakeTable{members: []routing.Target{stranger.target}})
	ans, unknown, why = r.Forward(t.Context(), 0, write())
	if ans != nil || unknown || !strings.HasPrefix(why, "every member of shard 0 answered as another server") {
		t.Fatalf("Forward = %+v, unknown %v, %q; want no answer, and not unknown", ans, unknown, why)
	}
	if !slices.Equal(obs.ended, []ended{{0, routing.OutcomeMisrouted, 1}}) {
		t.Errorf("observer saw %v, want misrouted after 1 attempt", obs.ended)
	}
}

// When the table says every member is DOWN the call ends before any attempt,
// with the table's detail in the message.
func TestForwardFailsAtOnceWhenAllDown(t *testing.T) {
	n := newNode(t, "storage-0-0", 0, answerWith(http.StatusOK, nil))
	r, obs := newRouter(t, &fakeTable{members: []routing.Target{n.target}, down: "no heartbeat for 5s"})
	ans, unknown, why := r.Forward(t.Context(), 0, write())
	if ans != nil || unknown || why != "every member of shard 0 is DOWN (no heartbeat for 5s)" {
		t.Fatalf("Forward = %+v, unknown %v, %q", ans, unknown, why)
	}
	if !slices.Equal(obs.ended, []ended{{0, routing.OutcomeAllDown, 0}}) {
		t.Errorf("observer saw %v, want all_down after 0 attempts", obs.ended)
	}
	if got := len(n.requests()); got != 0 {
		t.Errorf("a DOWN member was dialled %d times", got)
	}
}

// The first node reads the request in full and closes without answering, and
// every later attempt gets NO_LEADER. A mutation may have been proposed by
// that first node, and refusals that proposed nothing do not settle it
// (CONTRIBUTING.md, Invariants, 5). A read is never unknown, and neither is a
// mutation that every node refused before proposing.
func TestForwardUnknownOutcome(t *testing.T) {
	read := routing.Request{Method: http.MethodGet, Path: "/internal/data/kv:a"}
	for _, tc := range []struct {
		name    string
		req     routing.Request
		dropped bool // the first attempt is read in full and never answered
		unknown bool
	}{
		{"mutation read in full, never answered", write(), true, true},
		{"read never answered", read, true, false},
		{"mutation refused by every node", write(), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refuse := answerWith(http.StatusServiceUnavailable, internalapi.Error{Code: internalapi.NOLEADER, Retryable: true})
			var drop atomic.Bool
			drop.Store(tc.dropped)
			first := newNode(t, "storage-0-0", 0, func(w http.ResponseWriter, r *http.Request) {
				if drop.Swap(false) {
					panic(http.ErrAbortHandler) // newNode has read the body; close the connection
				}
				refuse(w, r)
			})
			second := newNode(t, "storage-0-1", 0, refuse)

			// End the call between attempts, after two rounds. A deadline could
			// cut an attempt off after it was sent, which is itself unknown.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rounds := 0
			table := &fakeTable{members: []routing.Target{first.target, second.target}, noMore: func() {
				if rounds++; rounds == 2 {
					cancel()
				}
			}}
			r, obs := newRouter(t, table)

			ans, unknown, why := r.Forward(ctx, 0, tc.req)
			if ans != nil || unknown != tc.unknown {
				t.Errorf("Forward = %+v, unknown %v, %q; want no answer and unknown %v", ans, unknown, why, tc.unknown)
			}
			if !strings.Contains(why, string(internalapi.NOLEADER)) {
				t.Errorf("why = %q, want the last attempt's NO_LEADER", why)
			}
			if !slices.Equal(obs.ended, []ended{{0, routing.OutcomeExhausted, 4}}) {
				t.Errorf("observer saw %v, want exhausted after 4 attempts", obs.ended)
			}
			f, s := first.requests(), second.requests()
			if len(f) != 2 || len(s) != 2 {
				t.Fatalf("the nodes got %d and %d requests, want 2 each", len(f), len(s))
			}
			for _, got := range slices.Concat(f, s) {
				if got.method != tc.req.Method || !bytes.Equal(got.body, tc.req.Body) {
					t.Errorf("node received %s %q, want %s %q every time", got.method, got.body, tc.req.Method, tc.req.Body)
				}
			}
		})
	}
}

// A ring refusal (409 RING_VERSION_MISMATCH, which never carries a Result)
// settles nothing about an earlier attempt that was sent and not answered:
// the call is still unknown. Alone it is the answer. The bodies are the
// storage node's own.
func TestForwardRingRefusalKeepsAnEarlierUnknown(t *testing.T) {
	two := uint64(2)
	refuse := answerWith(http.StatusConflict, internalapi.Error{Code: internalapi.RINGVERSIONMISMATCH,
		Message: "caller ringVersion 1, node has 2", Retryable: true, RingVersion: &two})
	drop := func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }
	for name, tc := range map[string]struct {
		first   http.HandlerFunc
		unknown bool
	}{"after an unanswered write": {drop, true}, "alone": {refuse, false}} {
		t.Run(name, func(t *testing.T) {
			first, second := newNode(t, "storage-0-0", 0, tc.first), newNode(t, "storage-0-1", 0, refuse)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r, _ := newRouter(t, &fakeTable{members: []routing.Target{first.target, second.target}, noMore: cancel})
			ans, unknown, why := r.Forward(ctx, 0, write())
			if unknown != tc.unknown {
				t.Fatalf("Forward = %+v, unknown %v, %q; want unknown %v", ans, unknown, why, tc.unknown)
			}
			if tc.unknown {
				if ans != nil || len(second.requests()) != 1 {
					t.Fatalf("Forward = %+v after %d refusals; want no answer, the unknown kept", ans, len(second.requests()))
				}
				return
			}
			if ans == nil || ans.Status != http.StatusConflict {
				t.Fatalf("Forward = %+v, %q; want the 409", ans, why)
			}
		})
	}
}
