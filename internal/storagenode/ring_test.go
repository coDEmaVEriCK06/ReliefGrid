package storagenode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ParthMalhotra07/ReliefGrid/internal/fsm"
	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/raftstore"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/storagenode/audit"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

func testRing(t *testing.T, version uint64, shards int) *ring.Ring {
	t.Helper()
	r, err := ring.Build(version, shards, 128)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func installCmd(t *testing.T, version, acceptFrom uint64, shards int) fsm.InstallRing {
	t.Helper()
	return fsm.InstallRing{Version: version, AcceptFrom: acceptFrom, Shards: shards, VNodesPerShard: 128,
		Checksum: testRing(t, version, shards).Checksum(), Shard: testShard}
}

// movedKey is a key testShard owns under from and no longer owns under to.
func movedKey(t *testing.T, from, to *ring.Ring, prefix, base string) (key, id string) {
	t.Helper()
	for n := range 10_000 {
		id = fmt.Sprintf("%s-%d", base, n)
		a, _ := from.Owner(prefix + id)
		if b, _ := to.Owner(prefix + id); a == testShard && b != testShard {
			return prefix + id, id
		}
	}
	t.Fatal("no key moves off the shard")
	return "", ""
}

// keptKey is a key testShard owns under every ring.
func keptKey(t *testing.T, prefix, base string, rings ...*ring.Ring) (key, id string) {
	t.Helper()
next:
	for n := range 10_000 {
		id = fmt.Sprintf("%s-%d", base, n)
		for _, r := range rings {
			if o, _ := r.Owner(prefix + id); o != testShard {
				continue next
			}
		}
		return prefix + id, id
	}
	t.Fatal("no key stays on the shard")
	return "", ""
}

// expectMismatch wants the 409 a refusal is: retryable, a known outcome, the
// shard's version, and no result key at all.
func expectMismatch(t *testing.T, what string, rec *httptest.ResponseRecorder, have uint64) {
	t.Helper()
	e := expectError(t, rec, http.StatusConflict, internalapi.RINGVERSIONMISMATCH)
	if !e.Retryable || e.OutcomeUnknown || e.RingVersion == nil || *e.RingVersion != have {
		t.Fatalf("%s: %+v, want retryable, a known outcome and ringVersion %d", what, e, have)
	}
	expectNoResult(t, what, rec)
}

func expectNoResult(t *testing.T, what string, rec *httptest.ResponseRecorder) {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if v, has := raw["result"]; has {
		t.Fatalf("%s: the body carries a result, %s: routing would take it for the committed outcome", what, v)
	}
}

// readPaths are the five versioned reads, on key (a res: key with id).
func readPaths(key, id string) map[string]string {
	return map[string]string{
		"record":    "/internal/data/" + key + "?",
		"closure":   "/internal/resources/" + id + "/closures/a-1?",
		"operation": "/internal/operations/op-1?key=" + key + "&",
		"outbox":    fmt.Sprintf("/internal/outbox?shard=%d&limit=10&", testShard),
		"scan":      "/internal/scan?kind=kv&limit=10&",
	}
}

func seedReads(t *testing.T, n *fakeNode, key, id string) {
	t.Helper()
	n.seed(t, store.CreateEntity{Meta: meta("op-1"), Key: key,
		Resource: &store.Resource{ID: id, Type: store.TypeWater, Name: "T", Geohash: "ttnfv8k", AvailableFrom: t0,
			AvailableUntil: t0 + 86_400_000, Status: store.ResourceAvailable, Reusable: true}})
	n.seed(t, store.CloseAttempt{Meta: meta("op-close"), ResourceKey: key, RequestID: "r-1",
		Attempt: store.Attempt{AttemptID: "a-1", ResourceID: id, Fingerprint: "fp"}, Disposition: store.ResourceAvailable, Reason: "cancelled"})
}

func ringVersionOf(t *testing.T, rec *httptest.ResponseRecorder) uint64 {
	t.Helper()
	return decodeJSON[struct {
		RingVersion uint64 `json:"ringVersion"`
	}](t, rec).RingVersion
}

// 14, 15. With no ring installed every read takes an optional ringVersion
// and checks one it is sent against the ring file, before reading.
func TestReadsCheckRingVersionAgainstTheFile(t *testing.T) {
	key, id := keyOn(t, loadRing(t), testShard, store.ResourceKeyPrefix, "s")
	for name, path := range readPaths(key, id) {
		t.Run(name, func(t *testing.T) {
			n := newFakeNode(t)
			seedReads(t, n, key, id)
			h := newTestServer(t, n).dataRoutes()
			get := func(q string) *httptest.ResponseRecorder {
				return do(t, h, call{method: http.MethodGet, path: path + q})
			}
			for _, q := range []string{"", "ringVersion=1"} {
				if rec := get(q); rec.Code != http.StatusOK || ringVersionOf(t, rec) != 1 {
					t.Fatalf("%q: %d %s, want 200 at the file's version 1", q, rec.Code, rec.Body.String())
				}
			}
			reads := len(n.modes)
			expectMismatch(t, name, get("ringVersion=2"), 1)
			expectError(t, get("ringVersion=x"), http.StatusBadRequest, internalapi.INVALID)
			if len(n.modes) != reads {
				t.Fatal("a refused read still read")
			}
		})
	}
}

// 15. Under an installed ring a read must name a version; one below
// acceptFrom is refused before reading, one above the installed ring only by
// the read itself, as this replica may be the one that is behind.
func TestReadsUnderAnInstalledRing(t *testing.T) {
	r3, r4 := testRing(t, 3, 3), testRing(t, 4, 3)
	key, id := keptKey(t, store.ResourceKeyPrefix, "s", r3, r4)
	for name, path := range readPaths(key, id) {
		t.Run(name, func(t *testing.T) {
			n := newFakeNode(t)
			seedReads(t, n, key, id)
			n.seed(t, installCmd(t, 4, 3, 3))
			h := newTestServer(t, n).dataRoutes()
			get := func(q string) *httptest.ResponseRecorder {
				return do(t, h, call{method: http.MethodGet, path: path + q})
			}
			for _, v := range []int{3, 4} {
				if rec := get(fmt.Sprintf("ringVersion=%d", v)); rec.Code != http.StatusOK || ringVersionOf(t, rec) != 4 {
					t.Fatalf("version %d: %d %s, want 200 checked against ring 4", v, rec.Code, rec.Body.String())
				}
			}
			reads := len(n.modes)
			expectNoResult(t, "missing", get(""))
			expectError(t, get(""), http.StatusBadRequest, internalapi.INVALID)
			expectMismatch(t, "retired version", get("ringVersion=2"), 4)
			if len(n.modes) != reads {
				t.Fatal("refused before reading, yet a read started")
			}
			expectMismatch(t, "newer version", get("ringVersion=5"), 4)
			if len(n.modes) != reads+1 {
				t.Fatal("a version newer than this replica's was refused without asking the leader's FSM")
			}
		})
	}
}

// 26. A ring installed after the fence: 409, for every read. A read that
// sent no version was fine when it was admitted; it is told to send one.
func TestReadRefusedWhenARingIsInstalledAfterTheFence(t *testing.T) {
	key, id := keptKey(t, store.ResourceKeyPrefix, "s", testRing(t, 1, 3), testRing(t, 2, 3))
	for name, path := range readPaths(key, id) {
		for _, installed := range []bool{false, true} { // is ring 1 installed before the read?
			t.Run(fmt.Sprintf("%s, ring 1 installed %v", name, installed), func(t *testing.T) {
				n := newFakeNode(t)
				seedReads(t, n, key, id)
				if installed {
					n.seed(t, installCmd(t, 1, 1, 3))
				}
				n.inRead = func() { n.seed(t, installCmd(t, 2, 2, 3)); n.inRead = nil }
				rec := do(t, newTestServer(t, n).dataRoutes(), call{method: http.MethodGet, path: path + "ringVersion=1"})
				expectMismatch(t, name, rec, 2)
			})
		}
		t.Run(name+", no version", func(t *testing.T) {
			n := newFakeNode(t)
			seedReads(t, n, key, id)
			n.inRead = func() { n.seed(t, installCmd(t, 2, 2, 3)); n.inRead = nil }
			expectError(t, do(t, newTestServer(t, n).dataRoutes(), call{method: http.MethodGet, path: path}), http.StatusBadRequest, internalapi.INVALID)
		})
	}
}

// 15. The long-poll's second read is checked too.
func TestOutboxLongPollChecksBothReads(t *testing.T) {
	n := newFakeNode(t)
	n.seed(t, installCmd(t, 1, 1, 3))
	n.onWait = func() { n.seed(t, installCmd(t, 2, 2, 3)) }
	rec := do(t, newTestServer(t, n).dataRoutes(), call{method: http.MethodGet, path: fmt.Sprintf("/internal/outbox?shard=%d&limit=10&wait=1&ringVersion=1", testShard)})
	expectMismatch(t, "second read", rec, 2)
	if len(n.modes) != 2 {
		t.Fatalf("%d reads, want the refusal to come from the second", len(n.modes))
	}
}

// mutations are the nine mutation routes on keys of testShard, at version v.
func mutations(reqID, resID, kvKey string, v uint64) map[string]call {
	attempt := store.Attempt{AttemptID: "a-1", ResourceID: resID, Fingerprint: "fp"}
	body := func(extra map[string]any) map[string]any {
		b := map[string]any{"operationId": "op-m", "at": t0, "ringVersion": v}
		for k, x := range extra {
			b[k] = x
		}
		return b
	}
	post := func(path string, extra map[string]any) call {
		return call{method: http.MethodPost, path: path, body: body(extra)}
	}
	return map[string]call{
		"create": {method: http.MethodPut, path: "/internal/data/" + kvKey, header: map[string]string{"If-None-Match": "*"}, body: body(map[string]any{"value": 1})},
		"cas":    {method: http.MethodPut, path: "/internal/data/" + kvKey, header: map[string]string{"If-Match": `"1"`}, body: body(map[string]any{"value": 1})},
		"delete": {method: http.MethodDelete, path: fmt.Sprintf("/internal/data/%s?operationId=op-m&at=%d&ringVersion=%d", kvKey, t0, v), header: map[string]string{"If-Match": `"1"`}},
		"transition request": post("/internal/requests/"+reqID+"/transition", map[string]any{"expectedVersion": 1, "expectedStatus": "PENDING",
			"expectedAttemptId": "", "to": "MATCHING", "attempt": attempt}),
		"age":                 post("/internal/requests/"+reqID+"/age", map[string]any{"expectedVersion": 1, "agingIntervalMS": 1, "outbox": []store.OutboxEvent{}}),
		"retry":               post("/internal/requests/"+reqID+"/retry", map[string]any{"expectedVersion": 1, "nextAttemptAt": t0}),
		"transition resource": post("/internal/resources/"+resID+"/transition", map[string]any{"expectedVersion": 1, "status": "OFFLINE"}),
		"claim":               post("/internal/resources/"+resID+"/claim", map[string]any{"requestId": reqID, "attempt": attempt, "type": "WATER"}),
		"close": post("/internal/resources/"+resID+"/close-attempt", map[string]any{"requestId": reqID, "attempt": attempt,
			"disposition": "AVAILABLE", "reason": "cancelled"}),
		"published": post(fmt.Sprintf("/internal/outbox/published?shard=%d", testShard), map[string]any{"eventIds": []string{"ev-1"}}),
	}
}

// 14, 15, 17. Every mutation passes the caller's version down; only one
// below acceptFrom, or a foreign key at exactly the installed version, is
// refused early. The answer names the ring it was checked against.
func TestMutationsUnderAnInstalledRing(t *testing.T) {
	r3, r4 := testRing(t, 3, 3), testRing(t, 4, 5)
	_, reqID := keptKey(t, store.RequestKeyPrefix, "r", r3, r4)
	_, resID := keptKey(t, store.ResourceKeyPrefix, "s", r3, r4)
	kvKey, _ := keptKey(t, "", "kv:k", r3, r4)
	_, movedReq := movedKey(t, r3, r4, store.RequestKeyPrefix, "r")
	_, movedRes := movedKey(t, r3, r4, store.ResourceKeyPrefix, "s")
	movedKV, _ := movedKey(t, r3, r4, "", "kv:k")
	for name := range mutations(reqID, resID, kvKey, 4) {
		t.Run(name, func(t *testing.T) {
			n := newFakeNode(t)
			n.seed(t, installCmd(t, 4, 3, 5))
			h := newTestServer(t, n).dataRoutes()
			expectProposed := func(what string, want ...uint64) {
				t.Helper()
				if !reflect.DeepEqual(n.callers, want) {
					t.Fatalf("%s: proposed at %v, want %v", what, n.callers, want)
				}
			}
			expectMismatch(t, "retired", do(t, h, mutations(reqID, resID, kvKey, 2)[name]), 4)
			expectProposed("retired")
			for i, v := range []uint64{3, 4, 5} {
				rec := do(t, h, mutations(reqID, resID, kvKey, v)[name])
				if rec.Code != http.StatusOK || ringVersionOf(t, rec) != 4 {
					t.Fatalf("version %d: %d %s, want 200 checked against ring 4", v, rec.Code, rec.Body.String())
				}
				expectProposed("current", []uint64{3, 4, 5}[:i+1]...)
			}
			if name == "published" {
				return // no key
			}
			n.callers = nil
			rec := do(t, h, mutations(movedReq, movedRes, movedKV, 4)[name])
			expectError(t, rec, http.StatusBadRequest, internalapi.INVALID)
			expectNoResult(t, "foreign key", rec)
			expectProposed("foreign key at the installed version")
			do(t, h, mutations(movedReq, movedRes, movedKV, 3)[name])
			expectProposed("foreign key at an older version: the leader decides", 3)
		})
	}
}

// 16. How a refusal by the state machine is answered.
func TestRefusalMapping(t *testing.T) {
	kvKey, _ := keyOn(t, loadRing(t), testShard, "", "kv:cfg")
	for name, tc := range map[string]struct {
		err     fsm.RingRefusedError
		invalid bool
	}{
		"older version":              {fsm.RingRefusedError{Caller: 1, AcceptFrom: 2, Installed: 2}, false},
		"newer version":              {fsm.RingRefusedError{Caller: 3, AcceptFrom: 2, Installed: 2}, false},
		"foreign key, same version":  {fsm.RingRefusedError{Caller: 2, AcceptFrom: 1, Installed: 2, NotOwner: true, Key: kvKey}, true},
		"foreign key, older version": {fsm.RingRefusedError{Caller: 1, AcceptFrom: 1, Installed: 2, NotOwner: true, Key: kvKey}, false},
	} {
		t.Run(name, func(t *testing.T) {
			n := newFakeNode(t)
			n.applyErr = &tc.err
			write := do(t, newTestServer(t, n).dataRoutes(), mutations("r", "s", kvKey, 1)["create"])
			n.readErr = &tc.err
			read := do(t, newTestServer(t, n).dataRoutes(), call{method: http.MethodGet, path: "/internal/data/" + kvKey + "?ringVersion=1"})
			for what, rec := range map[string]*httptest.ResponseRecorder{"write": write, "read": read} {
				if !tc.invalid {
					expectMismatch(t, what, rec, 2)
					continue
				}
				if e := expectError(t, rec, http.StatusBadRequest, internalapi.INVALID); e.Retryable || e.OutcomeUnknown {
					t.Fatalf("%s: %+v, want a plain refusal", what, e)
				}
				expectNoResult(t, what, rec)
			}
		})
	}
}

// 18. Status names the feature always, gated or not, and the installed ring
// once there is one; ringVersion is the version in force.
func TestStatusReportsTheRing(t *testing.T) {
	type ringStatus struct {
		RingVersion uint64         `json:"ringVersion"`
		Features    []string       `json:"features"`
		Ring        *fsm.RingState `json:"ring"`
	}
	n := newFakeNode(t)
	h := newTestServer(t, n).mgmtRoutes()
	status := func(h http.Handler) ringStatus {
		return decodeJSON[ringStatus](t, do(t, h, call{method: http.MethodGet, path: "/mgmt/status"}))
	}
	want := ringStatus{RingVersion: 1, Features: []string{"ring-epoch"}}
	if got := status(h); !reflect.DeepEqual(got, want) {
		t.Fatalf("dormant status = %+v, want %+v", got, want)
	}
	gated := NewGated(raftstore.Identity{PodName: testPod, GroupID: "shard-1", Shard: testShard, Incarnation: "i"}, false, GatedConfig{RingVersion: 1})
	if got := status(gated.MgmtRoutes()); !reflect.DeepEqual(got, want) {
		t.Fatalf("gated status = %+v, want %+v", got, want)
	}
	state := fsm.RingState(installCmd(t, 2, 1, 3))
	n.status.Ring = &state
	want.RingVersion, want.Ring = 2, &state
	if got := status(h); !reflect.DeepEqual(got, want) {
		t.Fatalf("status = %+v, want %+v", got, want)
	}
}

// 18. The digest answers name the ring in force in the snapshot they read.
func TestMerkleNamesTheRingInForce(t *testing.T) {
	n := newFakeNode(t)
	h := newTestServer(t, n).mgmtRoutes()
	for _, want := range []uint64{1, 2} { // the file's, then the installed one
		for _, q := range []string{"", "?table=records&bucket=0"} {
			rec := do(t, h, call{method: http.MethodGet, path: "/mgmt/merkle" + q, header: operatorAuth})
			if rec.Code != http.StatusOK || ringVersionOf(t, rec) != want {
				t.Fatalf("merkle%s: %d %.200s, want ringVersion %d", q, rec.Code, rec.Body.String(), want)
			}
		}
		n.seed(t, installCmd(t, 2, 1, 3))
	}
}

// startGroup is three bootstrapped storage nodes and their leader.
func startGroup(t *testing.T) (reps []*replica, leader *replica) {
	t.Helper()
	reps = startReplicas(t)
	var servers []bootstrapServer
	for _, r := range reps {
		servers = append(servers, bootstrapServer{ID: string(r.node.Identity().ServerID()), Address: string(r.node.Addr())})
	}
	if rec := httpDo(t, http.MethodPost, reps[0].mgmt.URL+"/mgmt/bootstrap", operatorAuth, bootstrapRequest{Servers: servers}); rec.Code != http.StatusOK {
		t.Fatalf("bootstrap: %d %s", rec.Code, rec.Body.String())
	}
	return reps, waitLeader(t, reps)
}

func mustInstall(t *testing.T, n *raftstore.Node, cmd fsm.InstallRing) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	if res, err := n.InstallRing(ctx, cmd); err != nil || res.Outcome != store.OutcomeOK {
		t.Fatalf("InstallRing(%d): %+v, %v", cmd.Version, res, err)
	}
}

func putKV(t *testing.T, h http.Handler, key, op string, v uint64) *httptest.ResponseRecorder {
	t.Helper()
	return do(t, h, call{method: http.MethodPut, path: "/internal/data/" + key, header: map[string]string{"If-None-Match": "*"},
		body: map[string]any{"operationId": op, "at": t0, "ringVersion": v, "value": 1}})
}

// 16, 28. Real replicas under ring 2, which still accepts version 1 and took
// a key away: the key is 400 at version 2 and 409 at version 1, for writes
// and keyed reads alike, and the operationId stays unused. The audit finds
// the replicas equal, each reporting the ring.
func TestInstalledRingOverHTTP(t *testing.T) {
	reps, leader := startGroup(t)
	r1, r2 := testRing(t, 1, 3), testRing(t, 2, 4)
	mustInstall(t, leader.node, installCmd(t, 1, 1, 3))
	mustInstall(t, leader.node, installCmd(t, 2, 1, 4))
	kept, _ := keptKey(t, "", "kv:kept", r1, r2)
	_, _ = movedKey(t, r1, r2, "", "kv:lost")
	lost, lostID := movedKey(t, r1, r2, store.ResourceKeyPrefix, "lost")
	h := leader.data.Config.Handler

	if rec := putKV(t, h, kept, "op-kept", 1); rec.Code != http.StatusOK || ringVersionOf(t, rec) != 2 {
		t.Fatalf("version 1 write: %d %s, want 200 under ring 2", rec.Code, rec.Body.String())
	}
	if rec := putKV(t, h, kept, "op-kept", 2); rec.Code != http.StatusOK || !decodeJSON[internalapi.MutationResponse](t, rec).Result.Replayed {
		t.Fatalf("version 2 retry: %d %s, want the replay", rec.Code, rec.Body.String())
	}
	expectMismatch(t, "newer version", putKV(t, h, kept, "op-new", 3), 2)

	expectMismatch(t, "lost key at version 1", putKV(t, h, lost, "op-lost", 1), 2)
	rec := putKV(t, h, lost, "op-lost", 2)
	expectError(t, rec, http.StatusBadRequest, internalapi.INVALID)
	expectNoResult(t, "lost key at version 2", rec)
	for name, path := range readPaths(lost, lostID) {
		if name == "outbox" || name == "scan" {
			continue // no key
		}
		expectMismatch(t, name+" at version 1", do(t, h, call{method: http.MethodGet, path: path + "ringVersion=1"}), 2)
		expectError(t, do(t, h, call{method: http.MethodGet, path: path + "ringVersion=2"}), http.StatusBadRequest, internalapi.INVALID)
	}
	for _, op := range []string{"op-lost", "op-new"} {
		expectError(t, do(t, h, call{method: http.MethodGet, path: "/internal/operations/" + op + "?ringVersion=2&key=" + kept}), http.StatusNotFound, internalapi.NOTFOUND)
	}
	if rec := putKV(t, h, func() string { k, _ := keptKey(t, "", "kv:again", r1, r2); return k }(), "op-lost", 2); rec.Code != http.StatusOK {
		t.Fatalf("the refused operationId on an owned key: %d %s, want 200", rec.Code, rec.Body.String())
	}

	var addrs []string
	for _, r := range reps {
		addrs = append(addrs, strings.TrimPrefix(r.mgmt.URL, "http://"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*waitFor)
	defer cancel()
	rep := audit.Run(ctx, audit.Config{Addrs: addrs, Token: testToken, Settle: waitFor, Poll: 20 * time.Millisecond})
	if rep.Verdict != audit.Equal {
		t.Fatalf("audit %s: %s %v", rep.Verdict, rep.Error, rep.Notes)
	}
	for _, p := range rep.Pods {
		if p.RingVersion != 2 || p.Ring == nil || p.Ring.Version != 2 || p.Ring.Shard != testShard {
			t.Fatalf("pod %+v, want installed ring 2", p)
		}
	}
}

// pausedNode holds each proposal between the handler's check and Raft.
type pausedNode struct {
	*raftstore.Node
	beforePropose func()
}

func (n *pausedNode) ApplyAt(ctx context.Context, ringVersion uint64, cmd any) (store.Result, uint64, error) {
	n.beforePropose()
	return n.Node.ApplyAt(ctx, ringVersion, cmd)
}

// 25. InstallRing(2) commits between a write's handler check and its
// proposal: the answer is 409 and nothing is written, whether or not ring 1
// was installed. The same operationId then commits at version 2.
func TestWriteRefusedWhenARingIsInstalledBeforeProposal(t *testing.T) {
	for _, installed := range []bool{false, true} {
		t.Run(fmt.Sprintf("ring 1 installed %v", installed), func(t *testing.T) {
			reps, leader := startGroup(t)
			if installed {
				mustInstall(t, leader.node, installCmd(t, 1, 1, 3))
			}
			key, _ := keptKey(t, "", "kv:race", testRing(t, 1, 3), testRing(t, 2, 3))
			held := false
			n := &pausedNode{Node: leader.node}
			n.beforePropose = func() {
				if !held { // the handler has already passed its check
					held = true
					mustInstall(t, leader.node, installCmd(t, 2, 2, 3))
				}
			}
			h := newTestServer(t, n).dataRoutes()
			rec := putKV(t, h, key, "op-race", 1)
			if !held {
				t.Fatal("the write never got past the handler")
			}
			expectMismatch(t, "raced write", rec, 2)
			expectError(t, do(t, h, call{method: http.MethodGet, path: "/internal/data/" + key + "?ringVersion=2"}), http.StatusNotFound, internalapi.NOTFOUND)
			expectError(t, do(t, h, call{method: http.MethodGet, path: "/internal/operations/op-race?ringVersion=2&key=" + key}), http.StatusNotFound, internalapi.NOTFOUND)
			if rec := putKV(t, h, key, "op-race", 2); rec.Code != http.StatusOK || decodeJSON[internalapi.MutationResponse](t, rec).Result.Replayed {
				t.Fatalf("the same operationId at version 2: %d %s, want a first commit", rec.Code, rec.Body.String())
			}
			at := leader.node.Status().AppliedIndex
			for _, r := range reps {
				ctx, cancel := context.WithTimeout(context.Background(), waitFor)
				err := r.node.WaitApplied(ctx, at)
				cancel()
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}
		})
	}
}
