package raftstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/ParthMalhotra07/ReliefGrid/internal/fsm"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

const ringVNodes = 16

func buildRing(t testing.TB, version uint64, shards int) *ring.Ring {
	t.Helper()
	r, err := ring.Build(version, shards, ringVNodes)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// installCmd is InstallRing with no shard: the node fills in its own.
func installCmd(t testing.TB, version, acceptFrom uint64, shards int) fsm.InstallRing {
	t.Helper()
	return fsm.InstallRing{Version: version, AcceptFrom: acceptFrom, Shards: shards, VNodesPerShard: ringVNodes,
		Checksum: buildRing(t, version, shards).Checksum()}
}

func mustInstall(t testing.TB, n *Node, cmd fsm.InstallRing) store.Result {
	t.Helper()
	res, err := n.InstallRing(testCtx(t), cmd)
	if err != nil || res.Outcome != store.OutcomeOK {
		t.Fatalf("InstallRing(%d): %+v, %v", cmd.Version, res, err)
	}
	return res
}

// kvOwned is a kv key shard 1, the test clusters' shard, owns under every
// ring in rings.
func kvOwned(t testing.TB, base string, rings ...*ring.Ring) string {
	t.Helper()
	for i := range 100_000 {
		key := fmt.Sprintf("kv:%s-%d", base, i)
		if !slices.ContainsFunc(rings, func(r *ring.Ring) bool { o, err := r.Owner(key); return err != nil || o != 1 }) {
			return key
		}
	}
	t.Fatal("no such key")
	return ""
}

func expectRefused(t *testing.T, what string, err error) *fsm.RingRefusedError {
	t.Helper()
	var refused *fsm.RingRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("%s: %v, want a *fsm.RingRefusedError", what, err)
	}
	if errors.Is(err, store.ErrUnknownOutcome) || errors.Is(err, ErrNotLeader) || errors.Is(err, ErrUnavailable) {
		t.Fatalf("%s: a refusal also reads as another failure: %v", what, err)
	}
	return refused
}

func logEntry(t *testing.T, n *Node, index uint64) string {
	t.Helper()
	var l raft.Log
	if err := n.logs.GetLog(index, &l); err != nil {
		t.Fatal(err)
	}
	return string(l.Data)
}

// 21, 8. While no ring is installed the log holds exactly today's bytes,
// whatever version the caller sent, and nothing reports a ring.
func TestDormantLogBytes(t *testing.T) {
	c := newBootstrappedCluster(t, testProfile)
	_, l := c.waitLeader()
	cmd := cas("op-1", "kv:a", 0, 1)
	res, ringVersion, err := l.ApplyAt(testCtx(t), 7, cmd)
	if err != nil || res.Outcome != store.OutcomeOK || ringVersion != 0 {
		t.Fatalf("ApplyAt = %+v, ring %d, %v", res, ringVersion, err)
	}
	body, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := logEntry(t, l, res.AppliedIndex), `{"op":"CompareAndSet","body":`+string(body)+`}`; got != want {
		t.Fatalf("log entry = %s\nwant        %s", got, want)
	}
	info, err := l.ReadAt(testCtx(t), ReadLinearizable, fsm.ReadCheck{RingVersion: 7, Key: "kv:a"}, func(ctx context.Context, r DataReader) error {
		_, err := r.ReadRecord(ctx, "kv:a")
		return err
	})
	if err != nil || info.RingVersion != 0 || info.Consistency != "linearizable" {
		t.Fatalf("ReadAt = %+v, %v", info, err)
	}
	if l.Ring() != nil || l.Status().Ring != nil {
		t.Fatalf("a ring is reported: %+v, %+v", l.Ring(), l.Status().Ring)
	}
}

// 8. Under a ring the entry carries the caller's version, not the node's.
func TestProposalCarriesTheCallersVersion(t *testing.T) {
	c := newBootstrappedCluster(t, testProfile)
	_, l := c.waitLeader()
	mustInstall(t, l, installCmd(t, 2, 1, 3))
	key := kvOwned(t, "a", buildRing(t, 2, 3))
	res, ringVersion, err := l.ApplyAt(testCtx(t), 1, cas("op-1", key, 0, 1))
	if err != nil || res.Outcome != store.OutcomeOK || ringVersion != 2 {
		t.Fatalf("ApplyAt = %+v, ring %d, %v; want OK, checked against ring 2", res, ringVersion, err)
	}
	if e := logEntry(t, l, res.AppliedIndex); !strings.HasSuffix(e, `,"ringVersion":1}`) {
		t.Fatalf("log entry = %s, want the caller's ringVersion 1", e)
	}
	// Without a caller version there is nothing to stamp: refused, once.
	last := l.raft.LastIndex()
	_, err = l.Apply(testCtx(t), cas("op-2", key, 1, 2))
	if e := expectRefused(t, "no version", err); e.Caller != 0 || e.Installed != 2 {
		t.Fatalf("refusal = %+v", e)
	}
	if got := l.raft.LastIndex(); got != last+1 {
		t.Fatalf("%d entries for a refused proposal, want 1", got-last)
	}
}

// 22. Three replicas apply the same InstallRings, writes and refusals and
// end with identical rows, also after a snapshot and restart, a restart from
// the log, and an InstallSnapshot to a lagging follower.
func TestInstallRingReplicates(t *testing.T) {
	c := newBootstrappedCluster(t, testProfile)
	li, l := c.waitLeader()
	r1, r2 := buildRing(t, 1, 3), buildRing(t, 2, 4)
	key := kvOwned(t, "a", r1, r2)

	v1 := installCmd(t, 1, 1, 3)
	v1.Shard = 9 // overwritten: a node installs only for its own shard
	mustInstall(t, l, v1)
	if got := l.Ring(); got == nil || got.Shard != 1 {
		t.Fatalf("installed %+v, want the node's shard 1", got)
	}
	mustInstall(t, l, installCmd(t, 1, 1, 3)) // again: no change
	if _, _, err := l.ApplyAt(testCtx(t), 1, cas("op-1", key, 0, 1)); err != nil {
		t.Fatal(err)
	}
	mustInstall(t, l, installCmd(t, 2, 2, 4))
	want := fsm.RingState(installCmd(t, 2, 2, 4))
	want.Shard = 1
	for name, bad := range map[string]fsm.InstallRing{
		"lower version":          installCmd(t, 1, 1, 3),
		"same version, other":    installCmd(t, 2, 2, 5),
		"lower acceptFrom":       installCmd(t, 3, 1, 4),
		"acceptFrom above":       installCmd(t, 3, 4, 4),
		"checksum of other ring": func() fsm.InstallRing { x := installCmd(t, 3, 3, 4); x.Shards = 5; return x }(),
	} {
		if res, err := l.InstallRing(testCtx(t), bad); err != nil || res.Outcome == store.OutcomeOK || res.Reason == "" {
			t.Fatalf("%s: %+v, %v; want a committed refusal with a reason", name, res, err)
		}
	}
	_, _, err := l.ApplyAt(testCtx(t), 1, cas("op-2", key, 1, 2))
	_ = expectRefused(t, "retired version", err)

	sameEverywhere := func(when string) {
		t.Helper()
		_, l := c.waitLeader()
		res, _, err := l.ApplyAt(testCtx(t), 2, cas("op-"+when, kvOwned(t, when, r2), 0, 1))
		if err != nil || res.Outcome != store.OutcomeOK {
			t.Fatalf("%s: write at version 2: %+v, %v", when, res, err)
		}
		waitAll(t, c, res.AppliedIndex)
		lead := dumpOf(t, l)
		for i, n := range c.nodes {
			if !reflect.DeepEqual(dumpOf(t, n), lead) {
				t.Fatalf("%s: node %d rows differ from the leader's", when, i)
			}
			if st := n.Status(); st.Ring == nil || *st.Ring != want {
				t.Fatalf("%s: node %d status ring = %+v, want %+v", when, i, st.Ring, want)
			}
		}
	}
	sameEverywhere("applied")

	fi, _ := c.follower(li)
	c.restart(fi) // from the log
	sameEverywhere("log-restart")

	if _, err := c.nodes[fi].Snapshot(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	c.restart(fi) // from its own snapshot
	if c.nodes[fi].Status().RestoredIndex == 0 {
		t.Fatal("the restart restored no snapshot")
	}
	sameEverywhere("snapshot-restart")

	li, l = c.waitLeader()
	fi, _ = c.follower(li)
	c.kill(fi)
	r3 := buildRing(t, 3, 4)                  // the same owners as ring 2, whose version stays accepted
	mustInstall(t, l, installCmd(t, 3, 2, 4)) // the follower must learn this from the snapshot
	want = fsm.RingState(installCmd(t, 3, 2, 4))
	want.Shard = 1
	for i := range 5 * int(testProfile.TrailingLogs) {
		if _, _, err := l.ApplyAt(testCtx(t), 3, cas(fmt.Sprintf("op-gap-%d", i), kvOwned(t, fmt.Sprintf("gap%d", i), r3), 0, i)); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := l.Snapshot(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	c.open(fi)
	if err := c.nodes[fi].WaitApplied(testCtx(t), snap.AppliedIndex); err != nil {
		t.Fatal(err)
	}
	if got := c.nodes[fi].Status().RestoredIndex; got != snap.AppliedIndex {
		t.Fatalf("restored %d, want the leader's snapshot at %d", got, snap.AppliedIndex)
	}
	sameEverywhere("installed-snapshot")
}

// 5. A refusal reaches the state machine as a typed response, moves the
// applied index and does not stop the replica.
func TestStateMachineSurvivesRefusal(t *testing.T) {
	sm := newTestStateMachine(t, "shard-1", 1)
	inst := installCmd(t, 1, 1, 3)
	inst.Shard = 1
	entry := func(body any) []byte {
		b, err := fsm.Encode(body)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	sm.Apply(&raft.Log{Index: 1, Type: raft.LogCommand, Data: entry(inst)})
	resp := sm.Apply(&raft.Log{Index: 2, Type: raft.LogCommand, Data: entry(cas("op-1", "kv:a", 0, 1))})
	if _, isResult := resp.(store.Result); isResult {
		t.Fatalf("a refusal came back as a store.Result: %+v", resp)
	}
	err, ok := resp.(error)
	if !ok {
		t.Fatalf("response %T, want an error", resp)
	}
	_ = expectRefused(t, "state machine", err)
	if got := sm.appliedIndex(); got != 2 {
		t.Fatalf("applied index %d after a refusal, want 2", got)
	}
}

// 24, 28. Through Raft: a retry under the next version replays, a retired
// one is refused, and both accepted versions are refused a foreign key with
// the operationId left unused.
func TestRingRuleThroughRaft(t *testing.T) {
	c := newBootstrappedCluster(t, testProfile)
	_, l := c.waitLeader()
	r1, r2, r3 := buildRing(t, 1, 3), buildRing(t, 2, 4), buildRing(t, 3, 4)
	key := kvOwned(t, "a", r1, r2, r3)
	mustInstall(t, l, installCmd(t, 1, 1, 3))
	cmd := cas("op-1", key, 0, 1)
	first, _, err := l.ApplyAt(testCtx(t), 1, cmd)
	if err != nil {
		t.Fatal(err)
	}
	mustInstall(t, l, installCmd(t, 2, 1, 4))
	// A key shard 1 lost with ring 2.
	lost := ""
	for i := 0; lost == ""; i++ {
		k := fmt.Sprintf("kv:lost-%d", i)
		a, _ := r1.Owner(k)
		if b, _ := r2.Owner(k); a == 1 && b != 1 {
			lost = k
		}
	}
	for _, v := range []uint64{1, 2} {
		again, _, err := l.ApplyAt(testCtx(t), v, cmd)
		if err != nil || !again.Replayed || again.AppliedIndex != first.AppliedIndex {
			t.Fatalf("retry at version %d = %+v, %v; want the replay of %+v", v, again, err, first)
		}
		_, _, err = l.ApplyAt(testCtx(t), v, cas("op-lost", lost, 0, 1))
		if e := expectRefused(t, "foreign key", err); !e.NotOwner || e.Installed != 2 || e.Caller != v {
			t.Fatalf("refusal = %+v", e)
		}
		if _, err := l.Read(testCtx(t), ReadStale, func(ctx context.Context, r Reader) error {
			_, err := r.Operation(ctx, "op-lost")
			return err
		}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("operation of a refused write: %v, want not found", err)
		}
		_, err = l.ReadAt(testCtx(t), ReadLinearizable, fsm.ReadCheck{RingVersion: v, Key: lost}, func(context.Context, DataReader) error { return nil })
		if e := expectRefused(t, "foreign read", err); !e.NotOwner || e.Installed != 2 || e.Caller != v {
			t.Fatalf("read refusal = %+v", e)
		}
	}
	mustInstall(t, l, installCmd(t, 3, 2, 4))
	_, _, err = l.ApplyAt(testCtx(t), 1, cmd)
	_ = expectRefused(t, "retry at a retired version", err)
}

// lagLeader commits install on l while its FSM is held just before applying
// it, and returns once it is held. release lets the FSM go on.
func lagLeader(t *testing.T, l *Node, install fsm.InstallRing) (release func(), installed <-chan applied) {
	t.Helper()
	held, let := make(chan struct{}), make(chan struct{})
	var once, stop atomic.Bool
	l.sm.setBeforeApply(func(uint64) {
		if once.CompareAndSwap(false, true) {
			close(held)
			<-let
		}
	})
	release = func() {
		if stop.CompareAndSwap(false, true) {
			close(let)
		}
	}
	t.Cleanup(release)
	done := make(chan applied, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		res, err := l.InstallRing(ctx, install)
		done <- applied{res, err}
	}()
	select {
	case <-held:
	case <-time.After(waitFor):
		t.Fatal("InstallRing never reached the leader's FSM")
	}
	return release, done
}

// 27, 9. A leader that has not applied a committed InstallRing yet proposes
// without a version; that entry is refused, and one more proposal, with the
// caller's version, succeeds.
func TestLaggingLeaderProposesOnceMore(t *testing.T) {
	for _, tc := range []struct {
		name    string
		caller  uint64
		ok      bool
		entries []string // suffix of each entry the write appended
	}{
		{"accepted version", 2, true, []string{`}}`, `,"ringVersion":2}`}},
		{"retired version", 1, false, []string{`}}`, `,"ringVersion":1}`}},
		{"no version", 0, false, []string{`}}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, sw := newSeamCluster(t)
			li, l := c.waitLeader()
			key := kvOwned(t, "a", buildRing(t, 2, 3))
			mustApply(t, l, cas("op-0", key, 0, 0))

			appended := make(chan uint64, 8)
			onAppend := func(e appendedEntry) {
				if e.OperationID == "op-1" {
					appended <- e.Index
				}
			}
			sw[li].afterAppend.Store(&onAppend)
			release, installed := lagLeader(t, l, installCmd(t, 2, 2, 3))

			type answer struct {
				res  store.Result
				ring uint64
				err  error
			}
			done := make(chan answer, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), waitFor)
				defer cancel()
				res, rv, err := l.ApplyAt(ctx, tc.caller, cas("op-1", key, 1, 1))
				done <- answer{res, rv, err}
			}()
			indexes := []uint64{<-appended} // proposed while the FSM has no ring
			release()
			if r := <-installed; r.err != nil || r.res.Outcome != store.OutcomeOK {
				t.Fatalf("InstallRing: %+v", r)
			}
			a := <-done
			if tc.ok {
				if a.err != nil || a.res.Outcome != store.OutcomeOK || a.res.Replayed || a.ring != 2 {
					t.Fatalf("write = %+v, ring %d, %v; want OK under ring 2", a.res, a.ring, a.err)
				}
			} else if e := expectRefused(t, "write", a.err); e.Caller != tc.caller || e.Installed != 2 {
				t.Fatalf("refusal = %+v", e)
			}
			for len(appended) > 0 {
				indexes = append(indexes, <-appended)
			}
			if len(indexes) != len(tc.entries) {
				t.Fatalf("%d proposals, want %d", len(indexes), len(tc.entries))
			}
			for i, suffix := range tc.entries {
				if e := logEntry(t, l, indexes[i]); !strings.HasSuffix(e, suffix) || i == 0 && strings.Contains(e, "ringVersion") {
					t.Fatalf("proposal %d = %s, want suffix %s", i, e, suffix)
				}
			}
			_, f := c.follower(li)
			compareAt(t, l, f, l.Status().AppliedIndex)
		})
	}
}

// 26. A ring installed after a read's fence and before its transaction
// refuses the read, for every kind of read and both fences.
func TestReadRefusedWhenRingChangesAfterFence(t *testing.T) {
	c := newBootstrappedCluster(t, testProfile)
	_, l := c.waitLeader()
	key := kvOwned(t, "a", buildRing(t, 1, 3))
	mustInstall(t, l, installCmd(t, 1, 1, 3))
	if _, _, err := l.ApplyAt(testCtx(t), 1, cas("op-1", key, 0, 1)); err != nil {
		t.Fatal(err)
	}
	next := uint64(2)
	for name, read := range map[string]struct {
		key string
		fn  func(context.Context, DataReader) error
	}{
		"record": {key, func(ctx context.Context, r DataReader) error { _, err := r.ReadRecord(ctx, key); return err }},
		"scan": {"", func(ctx context.Context, r DataReader) error {
			_, err := r.Scan(ctx, store.ScanQuery{Kind: store.KindKV, Limit: 10}, "")
			return err
		}},
		"outbox": {"", func(ctx context.Context, r DataReader) error { _, err := r.PendingOutbox(ctx, 10); return err }},
	} {
		for _, mode := range []ReadMode{ReadLinearizable, ReadStrong, ReadStale} {
			hook := func() { mustInstall(t, l, installCmd(t, next, next, 3)) }
			l.afterFence.Store(&hook)
			ran := false
			_, err := l.ReadAt(testCtx(t), mode, fsm.ReadCheck{RingVersion: next - 1, Key: read.key}, func(ctx context.Context, r DataReader) error {
				ran = true
				return read.fn(ctx, r)
			})
			l.afterFence.Store(nil)
			if e := expectRefused(t, name, err); e.Installed != next || ran {
				t.Fatalf("%s, mode %d: refusal %+v, reader ran %v", name, mode, e, ran)
			}
			next++
		}
	}
	// The same read at the version now installed succeeds and reports it.
	info, err := l.ReadAt(testCtx(t), ReadLinearizable, fsm.ReadCheck{RingVersion: next - 1}, func(ctx context.Context, r DataReader) error {
		recs, err := r.Scan(ctx, store.ScanQuery{Kind: store.KindKV, Limit: 10}, "")
		if len(recs) != 1 {
			t.Errorf("scan = %d records, want 1", len(recs))
		}
		return err
	})
	if err != nil || info.RingVersion != next-1 || info.AppliedIndex != l.Status().AppliedIndex {
		t.Fatalf("read = %+v, %v; want ring %d", info, err, next-1)
	}
}

// 13. Status pairs the ring with the applied index it took effect at: while
// rings are being installed no sample shows a ring beside an index before
// it, or an index at it without the ring.
func TestStatusRingMatchesAppliedIndex(t *testing.T) {
	c := newBootstrappedCluster(t, testProfile)
	li, l := c.waitLeader()
	_, f := c.follower(li)
	type sample struct{ index, ring uint64 }
	var samples []sample
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			s := f.Status()
			v := uint64(0)
			if s.Ring != nil {
				v = s.Ring.Version
			}
			samples = append(samples, sample{s.AppliedIndex, v})
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	at := map[uint64]uint64{} // ring version -> index
	var last uint64
	for v := uint64(1); v <= 40; v++ {
		last = mustInstall(t, l, installCmd(t, v, v, 3)).AppliedIndex
		at[v] = last
	}
	if err := f.WaitApplied(testCtx(t), last); err != nil {
		t.Fatal(err)
	}
	close(stop)
	<-stopped
	for _, s := range samples {
		if s.ring > 0 && s.index < at[s.ring] || at[s.ring+1] > 0 && s.index >= at[s.ring+1] {
			t.Fatalf("status shows ring %d at index %d; ring %d took effect at %d", s.ring, s.index, s.ring, at[s.ring])
		}
	}
}

// 10. A refused proposal's span has its own outcome and is no error.
func TestRefusedApplySpan(t *testing.T) {
	srs, tps := spanRecorders(t, 3)
	c := newTracedCluster(t, tps)
	li, l := c.waitLeader()
	mustInstall(t, l, installCmd(t, 2, 2, 3))
	_, _, err := l.ApplyAt(testCtx(t), 1, cas("op-1", "kv:a", 0, 1))
	_ = expectRefused(t, "write", err)
	spans := raftApplySpans(srs[li])
	s := spans[len(spans)-1]
	if v, _ := spanAttr(s, "raft.outcome"); v.AsString() != "RING_REFUSED" {
		t.Errorf("raft.outcome = %q, want RING_REFUSED", v.AsString())
	}
	if _, ok := spanAttr(s, "raft.index"); !ok {
		t.Error("a refused entry was committed, but its span has no raft.index")
	}
	if s.Status().Description != "" {
		t.Errorf("span status = %+v, want no error", s.Status())
	}
	if v, _ := spanAttr(spans[0], "raft.op"); v.AsString() != "InstallRing" {
		t.Errorf("raft.op = %q, want InstallRing", v.AsString())
	}
}
