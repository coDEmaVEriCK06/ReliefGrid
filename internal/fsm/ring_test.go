package fsm_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ParthMalhotra07/ReliefGrid/internal/fsm"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

const (
	ringShard  = 1
	ringVNodes = 16
)

// installRing is the command for a ring of shards shards with its real
// checksum, for ringShard.
func installRing(t *testing.T, version, acceptFrom uint64, shards int) fsm.InstallRing {
	t.Helper()
	r := buildRing(t, version, shards)
	return fsm.InstallRing{Version: version, AcceptFrom: acceptFrom, Shards: shards, VNodesPerShard: ringVNodes,
		Checksum: r.Checksum(), Shard: ringShard}
}

func buildRing(t *testing.T, version uint64, shards int) *ring.Ring {
	t.Helper()
	r, err := ring.Build(version, shards, ringVNodes)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// ownedID is the first id "<base>-<n>" for which every (ring, shard) pair in
// owners holds for prefix+id.
func ownedID(t *testing.T, prefix, base string, owners map[*ring.Ring]int) string {
	t.Helper()
	for n := range 100_000 {
		id, all := fmt.Sprintf("%s-%d", base, n), true
		for r, shard := range owners {
			got, err := r.Owner(prefix + id)
			if err != nil {
				t.Fatal(err)
			}
			all = all && got == shard
		}
		if all {
			return id
		}
	}
	t.Fatalf("no %s%s key with the owners asked for", prefix, base)
	return ""
}

// applyAt applies body as the next entry, carrying the caller's version.
func (h *harness) applyAt(version uint64, body any) (store.Result, error) {
	h.t.Helper()
	entry, err := fsm.EncodeAt(body, version)
	if err != nil {
		h.t.Fatalf("EncodeAt(%T): %v", body, err)
	}
	h.idx++
	h.log = append(h.log, entry)
	return h.f.Apply(h.idx, entry)
}

func (h *harness) mustApplyAt(version uint64, body any, want store.Outcome) store.Result {
	h.t.Helper()
	res, err := h.applyAt(version, body)
	if err != nil {
		h.t.Fatalf("Apply(%T) at ring %d: %v", body, version, err)
	}
	expectOutcome(h.t, fmt.Sprintf("%T at ring %d", body, version), res, want)
	return res
}

func dump(t *testing.T, f *fsm.FSM) map[string][]string {
	t.Helper()
	d, err := f.Dump(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// expectRefused applies body at version, wants the typed refusal, and checks
// that only applied_index moved.
func (h *harness) expectRefused(version uint64, body any) *fsm.RingRefusedError {
	h.t.Helper()
	before := dump(h.t, h.f)
	res, err := h.applyAt(version, body)
	var refused *fsm.RingRefusedError
	if !errors.As(err, &refused) {
		h.t.Fatalf("%T at ring %d = %+v, %v; want a *RingRefusedError", body, version, res, err)
	}
	if res != (store.Result{}) {
		h.t.Fatalf("a refusal came with a result: %+v", res)
	}
	if refused.Caller != version || refused.Installed == 0 {
		h.t.Fatalf("refusal = %+v, want caller %d and the installed version", refused, version)
	}
	expectOnlyIndexMoved(h.t, before, dump(h.t, h.f), h.idx)
	return refused
}

func expectOnlyIndexMoved(t *testing.T, before, after map[string][]string, index uint64) {
	t.Helper()
	for i, line := range before["meta"] {
		if strings.HasPrefix(line, "k=applied_index | ") {
			before["meta"][i] = fmt.Sprintf("k=applied_index | v=%d", index)
		}
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("more than applied_index changed:\n got %v\nwant %v", after, before)
	}
}

// dataCommand is one data command that commits when applied after seedFor.
type dataCommand struct {
	op  fsm.Op
	cmd func(id string) any // on the key prefix+id
	// prefix of the command's key; "" for a command with no key.
	prefix string
	want   store.Outcome
}

// dataCommands covers every data command. Each cmd succeeds on its key
// after seedFor has applied.
func dataCommands() []dataCommand {
	at := t0
	outbox := func(id string) []store.OutboxEvent { return []store.OutboxEvent{event("ev-" + id)} }
	return []dataCommand{
		{op: fsm.OpCreateEntity, prefix: store.RequestKeyPrefix, want: store.OutcomeOK, cmd: func(id string) any {
			return store.CreateEntity{Meta: meta("op-" + id), Key: store.RequestKey(id), Request: request(id, store.TypeWater), Outbox: outbox(id)}
		}},
		{op: fsm.OpCompareAndSet, prefix: "kv:", want: store.OutcomeOK, cmd: func(id string) any {
			return store.CompareAndSet{Meta: meta("op-" + id), Key: "kv:" + id, Value: json.RawMessage(`1`)}
		}},
		{op: fsm.OpTransitionRequest, prefix: store.RequestKeyPrefix, want: store.OutcomeOK, cmd: func(id string) any {
			a := attempt("a-"+id, "r9")
			return store.TransitionRequest{Meta: meta("op-" + id), Key: store.RequestKey(id), ExpectedVersion: 1,
				ExpectedStatus: store.RequestPending, To: store.RequestMatching, Attempt: &a, Outbox: outbox(id)}
		}},
		{op: fsm.OpAgeRequest, prefix: store.RequestKeyPrefix, want: store.OutcomeOK, cmd: func(id string) any {
			at := at + 1
			payload := fmt.Sprintf(`{"schemaVersion":1,"eventId":"ev-%s","entityId":"%s","entityVersion":2,"eventType":"request.retry","payload":{"requestId":"%s","workflowGeneration":0,"nextAttemptAt":%d,"urgency":3}}`, id, id, id, at)
			return store.AgeRequest{Meta: store.Meta{OperationID: "op-" + id, At: at}, Key: store.RequestKey(id), ExpectedVersion: 1, AgingIntervalMS: 1,
				Outbox: []store.OutboxEvent{{EventID: "ev-" + id, EventType: "request.retry", SchemaVersion: 1, Exchange: store.AgingWakeExchange,
					RoutingKey: store.AgingWakeRoutingKey, Payload: json.RawMessage(payload)}}}
		}},
		{op: fsm.OpRetryWorkflow, prefix: store.RequestKeyPrefix, want: store.OutcomeOK, cmd: func(id string) any {
			return store.RetryWorkflow{Meta: meta("op-" + id), Key: store.RequestKey(id), ExpectedVersion: 1, NextAttemptAt: at + 5, Outbox: outbox(id)}
		}},
		{op: fsm.OpTransitionResource, prefix: store.ResourceKeyPrefix, want: store.OutcomeOK, cmd: func(id string) any {
			return store.TransitionResource{Meta: meta("op-" + id), Key: store.ResourceKey(id), ExpectedVersion: 1, Status: store.ResourceOffline, Outbox: outbox(id)}
		}},
		{op: fsm.OpTryClaim, prefix: store.ResourceKeyPrefix, want: store.ClaimSuccess, cmd: func(id string) any {
			return tryClaim("op-"+id, id, "q1", attempt("a-"+id, id), store.TypeWater)
		}},
		{op: fsm.OpCloseAttempt, prefix: store.ResourceKeyPrefix, want: store.OutcomeOK, cmd: func(id string) any {
			return closeAttempt("op-"+id, id, "q1", attempt("a-"+id, id))
		}},
		{op: fsm.OpMarkOutboxPublished, want: store.OutcomeOK, cmd: func(id string) any {
			return store.MarkOutboxPublished{Meta: meta("op-" + id), EventIDs: []string{"ev-seed"}}
		}},
	}
}

func event(id string) store.OutboxEvent {
	return store.OutboxEvent{EventID: id, EventType: "x.y", SchemaVersion: 1, Exchange: "relief.events", RoutingKey: "x.y", Payload: json.RawMessage(`{}`)}
}

// seedFor creates the entity c acts on (or the event it marks).
func (h *harness) seedFor(c dataCommand, id string) {
	h.t.Helper()
	switch {
	case c.op == fsm.OpCreateEntity || c.op == fsm.OpCompareAndSet:
	case c.op == fsm.OpMarkOutboxPublished:
		expectOutcome(h.t, "seed event", h.apply(store.CreateEntity{Meta: meta("seed-ev"), Key: "kv:seed", Value: json.RawMessage(`1`),
			Outbox: []store.OutboxEvent{event("ev-seed")}}), store.OutcomeOK)
	case c.prefix == store.RequestKeyPrefix:
		expectOutcome(h.t, "seed "+id, h.apply(store.CreateEntity{Meta: meta("seed-" + id), Key: store.RequestKey(id), Request: request(id, store.TypeWater)}), store.OutcomeOK)
	default:
		createResource(h, resource(id, store.TypeWater, store.ResourceAvailable))
	}
}

// 21. Without a version every command's entry is byte for byte what it was
// before the envelope had one, and a version adds exactly one field.
func TestEntryBytes(t *testing.T) {
	seen := map[fsm.Op]bool{}
	for _, c := range dataCommands() {
		cmd := c.cmd("x")
		body, err := json.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		seen[c.op] = true
		plain := fmt.Sprintf(`{"op":%q,"body":%s}`, c.op, body)
		if got := mustEncode(t, cmd); string(got) != plain {
			t.Errorf("%s: Encode = %s\nwant %s", c.op, got, plain)
		}
		if got, err := fsm.EncodeAt(cmd, 0); err != nil || string(got) != plain {
			t.Errorf("%s: EncodeAt(0) = %s, %v\nwant %s", c.op, got, err, plain)
		}
		versioned := fmt.Sprintf(`{"op":%q,"body":%s,"ringVersion":7}`, c.op, body)
		if got, err := fsm.EncodeAt(cmd, 7); err != nil || string(got) != versioned {
			t.Errorf("%s: EncodeAt(7) = %s, %v\nwant %s", c.op, got, err, versioned)
		}
	}
	if len(seen) != 9 {
		t.Fatalf("covered %d data commands, want all 9: %v", len(seen), seen)
	}
}

// With no ring installed a version in the entry changes nothing: same
// result, same rows, same payload hash.
func TestVersionIgnoredWithoutRing(t *testing.T) {
	for _, c := range dataCommands() {
		t.Run(string(c.op), func(t *testing.T) {
			plain, versioned := newHarness(t), newHarness(t)
			plain.seedFor(c, "x")
			versioned.seedFor(c, "x")
			a := plain.mustApplyAt(0, c.cmd("x"), c.want)
			b := versioned.mustApplyAt(9, c.cmd("x"), c.want)
			if a != b || !reflect.DeepEqual(dump(t, plain.f), dump(t, versioned.f)) {
				t.Fatalf("a version changed a dormant apply:\n%+v %v\n%+v %v", a, dump(t, plain.f), b, dump(t, versioned.f))
			}
		})
	}
}

// 22. The InstallRing rules. Every refusal is a committed outcome with a
// reason that changes nothing but applied_index.
func TestInstallRingRules(t *testing.T) {
	with := func(c fsm.InstallRing, edit func(*fsm.InstallRing)) fsm.InstallRing { edit(&c); return c }
	v3 := installRing(t, 3, 2, 3)
	installed := []fsm.InstallRing{v3}
	for _, tc := range []struct {
		name  string
		prior []fsm.InstallRing
		cmd   fsm.InstallRing
		ok    bool
		moves bool // the ring row changes
	}{
		{"nothing installed", nil, v3, true, true},
		{"nothing installed, shard outside the ring", nil, with(v3, func(c *fsm.InstallRing) { c.Shard = 7 }), true, true},
		{"acceptFrom 0", nil, with(v3, func(c *fsm.InstallRing) { c.AcceptFrom = 0 }), false, false},
		{"acceptFrom above version", nil, with(v3, func(c *fsm.InstallRing) { c.AcceptFrom = 4 }), false, false},
		{"acceptFrom equal to version", nil, with(v3, func(c *fsm.InstallRing) { c.AcceptFrom = 3 }), true, true},
		{"checksum of another ring", nil, with(v3, func(c *fsm.InstallRing) { c.Checksum = buildRing(t, 4, 3).Checksum() }), false, false},
		{"garbage checksum", nil, with(v3, func(c *fsm.InstallRing) { c.Checksum = "sha256:x" }), false, false},
		{"other vnodes under the same checksum", nil, with(v3, func(c *fsm.InstallRing) { c.VNodesPerShard++ }), false, false},
		{"version 0", nil, with(v3, func(c *fsm.InstallRing) { c.Version, c.AcceptFrom = 0, 0 }), false, false},
		{"no shards", nil, with(v3, func(c *fsm.InstallRing) { c.Shards = 0 }), false, false},
		{"same again", installed, v3, true, false},
		{"same version, other acceptFrom", installed, with(v3, func(c *fsm.InstallRing) { c.AcceptFrom = 3 }), false, false},
		{"same version, other shard", installed, with(v3, func(c *fsm.InstallRing) { c.Shard = 2 }), false, false},
		{"same version, other shards", installed, installRing(t, 3, 2, 4), false, false},
		{"lower version", installed, installRing(t, 2, 2, 3), false, false},
		{"higher version", installed, installRing(t, 4, 4, 4), true, true},
		{"higher version, same acceptFrom", installed, installRing(t, 4, 2, 4), true, true},
		{"higher version, other shard", installed, with(installRing(t, 4, 4, 4), func(c *fsm.InstallRing) { c.Shard = 2 }), false, false},
		{"higher version, bad checksum", installed, with(installRing(t, 4, 4, 4), func(c *fsm.InstallRing) { c.Checksum = v3.Checksum }), false, false},
		// A retired version never becomes valid again.
		{"higher version, lower acceptFrom", installed, installRing(t, 4, 1, 4), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			for _, p := range tc.prior {
				expectOutcome(t, "prior", h.apply(p), store.OutcomeOK)
			}
			before, prior := dump(t, h.f), h.f.Ring()
			res := h.apply(tc.cmd)
			if (res.Outcome == store.OutcomeOK) != tc.ok || (res.Reason == "") != tc.ok || res.AppliedIndex != h.idx || res.OperationID != "" {
				t.Fatalf("result = %+v, want ok=%v, with a reason only on a refusal", res, tc.ok)
			}
			if !tc.moves {
				expectOnlyIndexMoved(t, before, dump(t, h.f), h.idx)
				if h.f.Ring() != prior {
					t.Fatalf("ring in memory = %+v, want it unchanged", h.f.Ring())
				}
				return
			}
			want, err := json.Marshal(tc.cmd)
			if err != nil {
				t.Fatal(err)
			}
			d := dump(t, h.f)
			if !slices.Contains(d["meta"], "k=ring | v="+string(want)) || len(d["operation_results"]) != 0 {
				t.Fatalf("meta = %v, operation results %v; want the ring row %s and no result", d["meta"], d["operation_results"], want)
			}
			if got := h.f.Ring(); got == nil || got.RingState != fsm.RingState(tc.cmd) {
				t.Fatalf("ring in memory = %+v, want %+v", got, tc.cmd)
			}
		})
	}
}

// 23. A refused command writes nothing, for every data command and every way
// a version can be wrong; the same operationId then commits.
func TestRefusedWriteLeavesNothing(t *testing.T) {
	r3 := buildRing(t, 3, 3)
	for _, c := range dataCommands() {
		t.Run(string(c.op), func(t *testing.T) {
			h := newHarness(t)
			id := ownedID(t, c.prefix, "own", map[*ring.Ring]int{r3: ringShard})
			h.seedFor(c, id)
			expectOutcome(t, "install", h.apply(installRing(t, 3, 2, 3)), store.OutcomeOK)
			for _, version := range []uint64{0, 1, 4} { // missing, retired, not installed yet
				if e := h.expectRefused(version, c.cmd(id)); e.NotOwner || e.Installed != 3 || e.AcceptFrom != 2 {
					t.Fatalf("refusal at %d = %+v, want a version refusal with installed 3, acceptFrom 2", version, e)
				}
			}
			if res := h.mustApplyAt(3, c.cmd(id), c.want); res.Replayed {
				t.Fatalf("first commit after refusals = %+v, want it not replayed", res)
			}
		})
	}
}

// 23, 28. A key the shard does not own is refused at the installed version
// and at an older accepted one, and the operationId stays unused.
func TestRefusedWriteForeignKey(t *testing.T) {
	r1, r3, r4 := buildRing(t, 1, 3), buildRing(t, 3, 3), buildRing(t, 4, 5)
	for _, c := range dataCommands() {
		if c.prefix == "" {
			continue // MarkOutboxPublished has no key
		}
		t.Run(string(c.op), func(t *testing.T) {
			h := newHarness(t)
			// Owned under ring 3, lost to another shard under ring 4.
			moved := ownedID(t, c.prefix, "moved", map[*ring.Ring]int{r3: ringShard, r4: 4})
			h.seedFor(c, moved)
			expectOutcome(t, "install 3", h.apply(installRing(t, 3, 3, 3)), store.OutcomeOK)
			expectOutcome(t, "install 4", h.apply(installRing(t, 4, 3, 5)), store.OutcomeOK)
			for _, version := range []uint64{3, 4} {
				if e := h.expectRefused(version, c.cmd(moved)); !e.NotOwner || e.Installed != 4 {
					t.Fatalf("refusal at %d = %+v, want not-owner under ring 4", version, e)
				}
			}
		})
	}
	// An unroutable key belongs to no shard.
	h := newHarness(t)
	expectOutcome(t, "install", h.apply(installRing(t, 1, 1, r1.Shards())), store.OutcomeOK)
	if e := h.expectRefused(1, store.CompareAndSet{Meta: meta("op-empty"), Value: json.RawMessage(`1`)}); !e.NotOwner {
		t.Fatalf("refusal of an empty key = %+v, want not-owner", e)
	}
}

// 24. The version is not part of an operation's identity: a retry under the
// next version replays the committed result, and one under a retired version
// is refused rather than replayed.
func TestRetryAcrossRingVersions(t *testing.T) {
	h := newHarness(t)
	id := ownedID(t, "kv:", "keep", map[*ring.Ring]int{buildRing(t, 1, 3): ringShard, buildRing(t, 2, 4): ringShard})
	cmd := store.CompareAndSet{Meta: meta("op-1"), Key: "kv:" + id, Value: json.RawMessage(`1`)}
	h.apply(installRing(t, 1, 1, 3))
	first := h.mustApplyAt(1, cmd, store.OutcomeOK)
	expectOutcome(t, "install 2", h.apply(installRing(t, 2, 2, 4)), store.OutcomeOK)

	replay := h.mustApplyAt(2, cmd, store.OutcomeOK)
	want := first
	want.Replayed = true
	if replay != want {
		t.Fatalf("retry at version 2 = %+v, want the stored result %+v", replay, want)
	}
	_ = h.expectRefused(1, cmd)
}

// 28. acceptFrom < version accepts both versions.
func TestAcceptFromWindow(t *testing.T) {
	h := newHarness(t)
	r2 := buildRing(t, 2, 3)
	h.apply(installRing(t, 2, 1, 3))
	for v := uint64(1); v <= 2; v++ {
		id := ownedID(t, "kv:", fmt.Sprintf("w%d", v), map[*ring.Ring]int{r2: ringShard})
		h.mustApplyAt(v, store.CompareAndSet{Meta: meta("op-" + id), Key: "kv:" + id, Value: json.RawMessage(`1`)}, store.OutcomeOK)
	}
}

// Malformed entries stay committed INVALID outcomes under a ring.
func TestMalformedEntryUnderRing(t *testing.T) {
	h := newHarness(t)
	h.apply(installRing(t, 1, 1, 3))
	for _, entry := range []string{`{"op":"Nope","body":{}}`, `{"op":"InstallRing","body":{"version":2,"extra":1}}`, `{"op":"CompareAndSet","body":{},"version":1}`} {
		expectOutcome(t, entry, h.applyEntry([]byte(entry)), store.OutcomeInvalid)
	}
}

func imageOf(t *testing.T, f *fsm.FSM) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "image.db")
	if err := f.VacuumInto(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	return path
}

// 22. An image carries the ring, and keeps enforcing it.
func TestImageCarriesRing(t *testing.T) {
	h := newHarness(t)
	cmd := installRing(t, 2, 2, 3)
	h.apply(cmd)
	img, err := fsm.OpenImage(context.Background(), imageOf(t, h.f))
	if err != nil {
		t.Fatalf("OpenImage: %v", err)
	}
	t.Cleanup(func() { _ = img.Close() })
	if got := img.Ring(); got == nil || got.RingState != fsm.RingState(cmd) {
		t.Fatalf("image ring = %+v, want %+v", got, cmd)
	}
	entry, err := fsm.EncodeAt(store.CompareAndSet{Meta: meta("op-1"), Key: "kv:a", Value: json.RawMessage(`1`)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	var refused *fsm.RingRefusedError
	if _, err := img.Apply(img.AppliedIndex()+1, entry); !errors.As(err, &refused) {
		t.Fatalf("write at a retired version on the image: %v, want a refusal", err)
	}
}

// 3. An image whose ring row is not one InstallRing could have written is
// refused.
func TestOpenImageRejectsBadRingRow(t *testing.T) {
	good := installRing(t, 2, 1, 3)
	row := func(edit func(*fsm.InstallRing)) string {
		c := good
		edit(&c)
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for name, v := range map[string]string{
		"not JSON":        `ring 2`,
		"empty":           ``,
		"unknown field":   strings.Replace(row(func(*fsm.InstallRing) {}), `{`, `{"x":1,`, 1),
		"not canonical":   " " + row(func(*fsm.InstallRing) {}),
		"wrong checksum":  row(func(c *fsm.InstallRing) { c.Checksum = buildRing(t, 3, 3).Checksum() }),
		"wrong shards":    row(func(c *fsm.InstallRing) { c.Shards = 4 }),
		"acceptFrom zero": row(func(c *fsm.InstallRing) { c.AcceptFrom = 0 }),
		"acceptFrom high": row(func(c *fsm.InstallRing) { c.AcceptFrom = 3 }),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t)
			expectOutcome(t, "install", h.apply(good), store.OutcomeOK)
			if err := h.f.CorruptRow(ctx, `UPDATE meta SET v = ? WHERE k = 'ring'`, v); err != nil {
				t.Fatal(err)
			}
			if f, err := fsm.OpenImage(ctx, imageOf(t, h.f)); err == nil {
				_ = f.Close()
				t.Fatalf("OpenImage accepted the ring row %q", v)
			}
		})
	}
}

// fileRing is an FSM on a file (reads on their own pool) with kv keys and
// the given rings installed.
func fileRing(t *testing.T, cmds ...any) (*fsm.FSM, func(version uint64, body any)) {
	t.Helper()
	f := fileReplicaOf(t, nil)
	apply := func(version uint64, body any) {
		t.Helper()
		entry, err := fsm.EncodeAt(body, version)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := f.Apply(f.AppliedIndex()+1, entry); err != nil || res.Outcome != store.OutcomeOK {
			t.Fatalf("Apply(%T) at %d = %+v, %v", body, version, res, err)
		}
	}
	for _, c := range cmds {
		apply(0, c)
	}
	return f, apply
}

// 6. A checked read applies the write rule: version, then ownership for a
// keyed read. It reports the version it saw, and checks nothing without a
// ring. A refused read never runs the reader.
func TestReadTxChecksTheRing(t *testing.T) {
	r3, r4 := buildRing(t, 3, 3), buildRing(t, 4, 5)
	kept := "kv:" + ownedID(t, "kv:", "kept", map[*ring.Ring]int{r3: ringShard, r4: ringShard})
	moved := "kv:" + ownedID(t, "kv:", "moved", map[*ring.Ring]int{r3: ringShard, r4: 4})
	f, apply := fileRing(t)
	read := func(c fsm.ReadCheck) (version uint64, ran bool, err error) {
		version, err = f.ReadTx(context.Background(), c, func(context.Context, fsm.View) error { ran = true; return nil })
		return version, ran, err
	}
	for _, c := range []fsm.ReadCheck{{}, {RingVersion: 9}, {RingVersion: 9, Key: moved}} {
		if v, ran, err := read(c); v != 0 || !ran || err != nil {
			t.Fatalf("read %+v without a ring = %d, ran %v, %v; want no check", c, v, ran, err)
		}
	}
	apply(0, installRing(t, 3, 3, 3))
	apply(0, installRing(t, 4, 3, 5))
	for _, tc := range []struct {
		check    fsm.ReadCheck
		ok       bool
		notOwner bool
	}{
		{fsm.ReadCheck{RingVersion: 4}, true, false},
		{fsm.ReadCheck{RingVersion: 3}, true, false},
		{fsm.ReadCheck{RingVersion: 4, Key: kept}, true, false},
		{fsm.ReadCheck{RingVersion: 3, Key: kept}, true, false},
		{fsm.ReadCheck{}, false, false},
		{fsm.ReadCheck{RingVersion: 2}, false, false},
		{fsm.ReadCheck{RingVersion: 5}, false, false},
		{fsm.ReadCheck{RingVersion: 5, Key: moved}, false, false}, // the version comes first
		{fsm.ReadCheck{RingVersion: 4, Key: moved}, false, true},
		{fsm.ReadCheck{RingVersion: 3, Key: moved}, false, true},
	} {
		v, ran, err := read(tc.check)
		var refused *fsm.RingRefusedError
		switch {
		case tc.ok:
			if v != 4 || !ran || err != nil {
				t.Errorf("read %+v = %d, ran %v, %v; want version 4", tc.check, v, ran, err)
			}
		case !errors.As(err, &refused) || ran || refused.Installed != 4 || refused.NotOwner != tc.notOwner || refused.Caller != tc.check.RingVersion:
			t.Errorf("read %+v = ran %v, %v; want a refusal by ring 4, notOwner %v", tc.check, ran, err, tc.notOwner)
		}
	}
}

// Every View method reads inside the transaction (on an in-memory database
// a read outside it would deadlock on the one connection) and returns what
// the FSM method does.
func TestViewReads(t *testing.T) {
	ctx := testContext(t)
	h := newHarness(t)
	createResource(h, resource("r1", store.TypeWater, store.ResourceAvailable))
	h.apply(closeAttempt("close-1", "r1", "q1", attempt("a1", "r1")))
	h.apply(store.CreateEntity{Meta: meta("c-q1"), Key: store.RequestKey("q1"), Request: request("q1", store.TypeWater), Outbox: []store.OutboxEvent{event("ev-1")}})
	type all struct {
		rec  store.Record
		cl   store.Closure
		scan []store.Record
		evs  []store.OutboxEvent
		op   store.Result
	}
	type reader interface {
		ReadRecord(ctx context.Context, key string) (store.Record, error)
		ReadClosure(ctx context.Context, resourceKey, attemptID string) (store.Closure, error)
		Scan(ctx context.Context, q store.ScanQuery, after string) ([]store.Record, error)
		PendingOutbox(ctx context.Context, limit int) ([]store.OutboxEvent, error)
		Operation(ctx context.Context, operationID string) (store.Result, error)
	}
	collect := func(ctx context.Context, r reader) (a all, err error) {
		var errs [5]error
		a.rec, errs[0] = r.ReadRecord(ctx, "res:r1")
		a.cl, errs[1] = r.ReadClosure(ctx, "res:r1", "a1")
		a.scan, errs[2] = r.Scan(ctx, store.ScanQuery{Kind: store.KindResource, Limit: 10}, "")
		a.evs, errs[3] = r.PendingOutbox(ctx, 10)
		a.op, errs[4] = r.Operation(ctx, "c-q1")
		return a, errors.Join(errs[:]...)
	}
	want, err := collect(ctx, h.f)
	if err != nil {
		t.Fatal(err)
	}
	var got all
	if _, err := h.f.ReadTx(ctx, fsm.ReadCheck{}, func(ctx context.Context, v fsm.View) (err error) {
		got, err = collect(ctx, v)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) || len(got.scan) != 1 || len(got.evs) != 1 {
		t.Fatalf("View read %+v\nwant %+v", got, want)
	}
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10e9)
	t.Cleanup(cancel)
	return ctx
}

// 26. The ring row is the transaction's own first read. A ring installed
// before the transaction begins is seen by it; one installed after the
// check does not leak later data into a read checked against the old ring.
func TestReadTxCheckAndDataShareOneSnapshot(t *testing.T) {
	r2 := buildRing(t, 2, 3)
	key := "kv:" + ownedID(t, "kv:", "a", map[*ring.Ring]int{buildRing(t, 1, 3): ringShard, r2: ringShard})
	put := func(op string, expected uint64, v string) store.CompareAndSet {
		return store.CompareAndSet{Meta: meta(op), Key: key, ExpectedVersion: expected, Value: json.RawMessage(v)}
	}
	read := func(f *fsm.FSM) (uint64, string, error) {
		var val string
		v, err := f.ReadTx(context.Background(), fsm.ReadCheck{RingVersion: 1, Key: key}, func(ctx context.Context, r fsm.View) error {
			rec, err := r.ReadRecord(ctx, key)
			val = string(rec.Value)
			return err
		})
		return v, val, err
	}
	t.Run("installed before the transaction", func(t *testing.T) {
		f, apply := fileRing(t, installRing(t, 1, 1, 3))
		apply(1, put("op-1", 0, `1`))
		fsm.SetBeforeReadTx(t, func() { apply(0, installRing(t, 2, 2, 3)) })
		var refused *fsm.RingRefusedError
		if _, val, err := read(f); !errors.As(err, &refused) || refused.Installed != 2 || val != "" {
			t.Fatalf("read = %q, %v; want a refusal by ring 2", val, err)
		}
	})
	t.Run("installed after the check", func(t *testing.T) {
		f, apply := fileRing(t, installRing(t, 1, 1, 3))
		apply(1, put("op-1", 0, `1`))
		fsm.SetAfterReadRing(t, func() {
			apply(0, installRing(t, 2, 2, 3))
			apply(2, put("op-2", 1, `2`))
		})
		if v, val, err := read(f); v != 1 || val != `1` || err != nil {
			t.Fatalf("read = ring %d, %q, %v; want ring 1 and the value of that snapshot, 1", v, val, err)
		}
	})
}

// 7. The digest reports the ring beside the root, does not hash it, and
// still refuses any other meta key.
func TestMerkleReportsRing(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	plain, err := h.f.Merkle(ctx, fsm.AnyIndex)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(plain.Summary); strings.Contains(string(b), "ring") {
		t.Fatalf("summary without a ring = %s", b)
	}
	cmd := installRing(t, 2, 1, 3)
	h.apply(cmd)
	rep, err := h.f.Merkle(ctx, h.idx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Summary.Ring == nil || *rep.Summary.Ring != fsm.RingState(cmd) || rep.Digest.Root != plain.Digest.Root {
		t.Fatalf("report = %+v, want ring %+v beside an unchanged root", rep.Summary, cmd)
	}
	if b, err := h.f.MerkleBucket(ctx, h.idx, "records", 0); err != nil || b.Ring == nil || *b.Ring != fsm.RingState(cmd) {
		t.Fatalf("bucket report ring = %+v, %v", b.Ring, err)
	}
	if err := h.f.CorruptRow(ctx, `INSERT INTO meta (k, v) VALUES ('ring2', '1')`); err != nil {
		t.Fatal(err)
	}
	if _, err := h.f.Merkle(ctx, h.idx); err == nil {
		t.Fatal("Merkle ignored an unknown meta key beside the ring")
	}
	if err := h.f.CorruptRow(ctx, `DELETE FROM meta WHERE k IN ('ring2', 'schema_version')`); err != nil {
		t.Fatal(err)
	}
	if _, err := h.f.Merkle(ctx, h.idx); err == nil {
		t.Fatal("Merkle counted the ring as one of the two required meta keys")
	}
}

// Replaying one log, refusals included, gives equal rows on every replica.
func TestRingLogReplaysEqually(t *testing.T) {
	h := newHarness(t)
	r2 := buildRing(t, 2, 4)
	h.apply(installRing(t, 1, 1, 3))
	for i := range 20 {
		_, _ = h.applyAt(uint64(i%3), store.CompareAndSet{Meta: meta(fmt.Sprintf("op-%d", i)), Key: fmt.Sprintf("kv:%d", i), Value: json.RawMessage(`1`)})
		if i == 9 {
			h.apply(installRing(t, 2, 1, r2.Shards()))
		}
	}
	replica := fileReplica(t)
	for i, e := range h.log {
		var refused *fsm.RingRefusedError
		if _, err := replica.Apply(uint64(i+1), e); err != nil && !errors.As(err, &refused) {
			t.Fatal(err)
		}
	}
	a, b := dump(t, h.f), dump(t, replica)
	if !maps.EqualFunc(a, b, slices.Equal) || len(a["records"]) == 0 {
		t.Fatalf("replay differs:\n%v\n%v", a, b)
	}
}

func fileReplica(t *testing.T) *fsm.FSM { return fileReplicaOf(t, nil) }
