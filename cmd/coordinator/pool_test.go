package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ParthMalhotra07/ReliefGrid/internal/auth"
	"github.com/ParthMalhotra07/ReliefGrid/internal/coordinator"
	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing/pooltest"
)

// serveOneNode runs the coordinator with internal auth on and client as its
// configured storage client, and registers a storage node that leads the
// shard owning key. It returns that node's server and a call for key.
func serveOneNode(t *testing.T, client *http.Client) (*pooltest.Server, func() error) {
	t.Helper()
	const pod, incarnation, key = "storage-0", "00000000-0000-4000-8000-000000000001", "kv:pool"
	rg, err := ring.Load("../../contracts/ring.yaml")
	if err != nil {
		t.Fatal(err)
	}
	shard, err := rg.Owner(key)
	if err != nil {
		t.Fatal(err)
	}
	node := pooltest.NewServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(auth.Header) != "test-token" {
			t.Error("the storage node was called without the node credential")
		}
		w.Header().Set(internalapi.HeaderServerID, pod+"/"+incarnation)
		w.Header().Set(internalapi.HeaderShard, fmt.Sprint(shard))
		_, _ = io.WriteString(w, "{}")
	}))

	ctx, cancel := context.WithCancel(t.Context())
	tokens := mountedAuth(t)
	ready, done := make(chan string, 1), make(chan error, 1)
	go func() {
		done <- run(ctx, config{InternalAuthEnabled: true, AppAuthFiles: tokens, NodeAuthFiles: tokens, NodeSenderTokenFile: tokens.Token,
			HTTPAddr: "127.0.0.1:0", RingPath: "../../contracts/ring.yaml",
			// One heartbeat must last the whole test.
			Coordinator: coordinator.Config{Client: client, SuspectAfter: time.Minute, DownAfter: 2 * time.Minute}}, ready)
	}()
	var addr string
	select {
	case addr = <-ready:
	case err := <-done:
		t.Fatalf("run: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("run after cancel: %v", err)
		}
	})

	caller := routing.NewPooledClient()
	t.Cleanup(caller.CloseIdleConnections)
	send := func(method, path string, body any) error {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, bytes.NewReader(raw))
		if err != nil {
			return err
		}
		req.Header.Set(auth.Header, "test-token")
		resp, err := caller.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		answer, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("%s %s: read answer: %w", method, path, err)
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, answer)
		}
		return nil
	}
	group, id := fmt.Sprintf("shard-%d", shard), pod+"/"+incarnation
	if err := send(http.MethodPost, "/internal/nodes/register", internalapi.NodeRegistration{NodeId: pod, GroupId: group, ShardId: shard,
		Incarnation: incarnation, Address: strings.TrimPrefix(node.URL, "http://"), ProtocolVersion: 1, SchemaVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if err := send(http.MethodPost, "/internal/nodes/heartbeat", internalapi.Heartbeat{NodeId: pod, GroupId: group, ShardId: shard,
		Incarnation: incarnation, Health: internalapi.HealthOk, Term: 1, AppliedIndex: 1, CommitIndex: 1, LeaderId: &id,
		Configuration: &internalapi.RaftConfiguration{Index: 1, Committed: true,
			Servers: []internalapi.RaftServer{{Id: id, Address: pod + ":7000", Suffrage: internalapi.RaftServerSuffrageVoter}}}}); err != nil {
		t.Fatal(err)
	}
	return node, func() error { return send(http.MethodGet, "/internal/data/"+key, nil) }
}

// With internal auth on, the client that auth wraps is still the pooled one:
// connections to a storage node are kept between bursts of calls.
func TestInternalAuthKeepsTheConnectionPool(t *testing.T) {
	node, call := serveOneNode(t, nil)
	node.ExpectReuse(t, call)
}

// A configured client is wrapped, not replaced: http.DefaultTransport's
// settings still show as new connections in every round.
func TestInternalAuthKeepsAConfiguredClient(t *testing.T) {
	plain := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(plain.CloseIdleConnections)
	client := &http.Client{Transport: plain}
	node, call := serveOneNode(t, client)
	totals := node.Run(t, call)
	if totals[1] <= totals[0] || client.Transport != http.RoundTripper(plain) {
		t.Errorf("totals %v, transport %T; want the configured client, unchanged", totals, client.Transport)
	}
}
