package raftstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"

	"github.com/ParthMalhotra07/ReliefGrid/internal/fsm"
	"github.com/ParthMalhotra07/ReliefGrid/internal/raftstore"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/storagenode"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// 26, end to end: a real node behind its real routes. A read passes the
// handler's check and its fence, InstallRing(2) commits, and the read then
// answers 409 RING_VERSION_MISMATCH: for a record, a scan and the outbox.
func TestReadRaceOverHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	root := t.TempDir()
	n, err := raftstore.Open(ctx, raftstore.Config{
		PodName: "storage-1-0", GroupID: "shard-1", Shard: 1, DataDir: filepath.Join(root, "pvc"), FSMDir: filepath.Join(root, "emptydir"),
		BindAddr: "127.0.0.1:0", AdvertiseAddr: "localhost:0",
		Profile: raftstore.Profile{Name: "test", SnapshotThreshold: 1 << 30, TrailingLogs: 64, SnapshotInterval: time.Hour,
			HeartbeatTimeout: 200 * time.Millisecond, ElectionTimeout: 200 * time.Millisecond, LeaderLeaseTimeout: 100 * time.Millisecond},
		Logger: hclog.NewNullLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.Bootstrap(ctx, []raft.Server{{ID: n.Identity().ServerID(), Address: n.Addr()}}); err != nil {
		t.Fatal(err)
	}
	for n.Status().State != raft.Leader.String() {
		if ctx.Err() != nil {
			t.Fatal("no leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	r1, err := ring.Build(1, 3, 128)
	if err != nil {
		t.Fatal(err)
	}
	install := func(version uint64) {
		r, err := ring.Build(version, 3, 128)
		if err != nil {
			t.Error(err)
			return
		}
		res, err := n.InstallRing(ctx, fsm.InstallRing{Version: version, AcceptFrom: version, Shards: 3, VNodesPerShard: 128, Checksum: r.Checksum()})
		if err != nil || res.Outcome != store.OutcomeOK {
			t.Errorf("InstallRing(%d): %+v, %v", version, res, err)
		}
	}
	key := ""
	for i := 0; key == ""; i++ {
		k := fmt.Sprintf("kv:race-%d", i)
		if o, _ := r1.Owner(k); o == 1 {
			key = k
		}
	}
	h := storagenode.New(n, storagenode.Config{Ring: r1, Shard: 1, PodName: "storage-1-0", Timeout: 5 * time.Second,
		LeaderHTTP: func(raft.ServerAddress) string { return "" }}).DataRoutes()
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		return rec
	}
	if res, err := n.Apply(ctx, store.CreateEntity{Meta: store.Meta{OperationID: "op-1", At: 1}, Key: key, Value: json.RawMessage(`1`)}); err != nil || res.Outcome != store.OutcomeOK {
		t.Fatalf("seed: %+v, %v", res, err)
	}

	installed := uint64(1)
	for _, path := range []string{"/internal/data/" + key + "?", "/internal/scan?kind=kv&limit=10&", "/internal/outbox?shard=1&limit=10&"} {
		for _, mode := range []string{"strong", "linearizable"} {
			next := installed + 1
			n.SetAfterFence(func() { install(next) })
			rec := get(fmt.Sprintf("%sconsistency=%s&ringVersion=%d", path, mode, installed))
			n.SetAfterFence(nil)
			var e map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
				t.Fatal(err)
			}
			if rec.Code != http.StatusConflict || e["code"] != "RING_VERSION_MISMATCH" || e["ringVersion"] != float64(next) || strings.Contains(rec.Body.String(), "result") {
				t.Fatalf("%s %s: %d %s, want 409 at ring %d", mode, path, rec.Code, rec.Body.String(), next)
			}
			installed = next
			if rec := get(fmt.Sprintf("%sconsistency=%s&ringVersion=%d", path, mode, installed)); rec.Code != http.StatusOK {
				t.Fatalf("%s %s at the installed version: %d %s", mode, path, rec.Code, rec.Body.String())
			}
		}
	}
}
