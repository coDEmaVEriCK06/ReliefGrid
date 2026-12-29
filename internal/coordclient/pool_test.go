package coordclient_test

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ParthMalhotra07/ReliefGrid/internal/auth"
	"github.com/ParthMalhotra07/ReliefGrid/internal/coordclient"
	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing/pooltest"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// coordinatorHandler serves the ring and answers every other call with a
// committed OK.
func coordinatorHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/internal/ring" {
		writeJSON(w, http.StatusOK, ringV1)
		return
	}
	writeJSON(w, http.StatusOK, internalapi.MutationResponse{RingVersion: 1, Result: okResult})
}

// The default client keeps its connections to the coordinator between bursts
// of calls, with and without internal auth around it.
func TestDefaultClientReusesCoordinatorConnections(t *testing.T) {
	for name, opts := range map[string][]coordclient.Option{
		"default options":  nil,
		"WithInternalAuth": {coordclient.WithInternalAuth(auth.SenderConfig{Token: "app-token"})},
	} {
		t.Run(name, func(t *testing.T) {
			// New's ring call is not held; round 1 reuses its connection.
			notRing := func(r *http.Request) bool { return r.URL.Path != "/internal/ring" }
			srv := pooltest.NewServer(t, notRing, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if opts != nil && r.Header.Get(auth.Header) != "app-token" {
					t.Errorf("%s arrived without the credential", r.URL.Path)
				}
				coordinatorHandler(w, r)
			}))
			c, err := coordclient.New(t.Context(), srv.URL, opts...)
			if err != nil {
				t.Fatal(err)
			}
			srv.ExpectReuse(t, func() error {
				_, err := c.CreateEntity(t.Context(), store.CreateEntity{Meta: meta("op-pool"), Key: "kv:pool", Value: json.RawMessage(`1`)})
				return err
			})
		})
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// WithHTTPClient's client is used as it is, also under WithInternalAuth.
func TestSuppliedClientIsUsedUnchanged(t *testing.T) {
	srv := pooltest.NewServer(t, func(*http.Request) bool { return false }, http.HandlerFunc(coordinatorHandler))
	var used atomic.Int32
	client := &http.Client{Timeout: 3 * time.Second, Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		used.Add(1)
		return http.DefaultTransport.RoundTrip(r)
	})}
	for _, opts := range [][]coordclient.Option{
		{coordclient.WithHTTPClient(client)},
		{coordclient.WithInternalAuth(auth.SenderConfig{Token: "app-token"}), coordclient.WithHTTPClient(client)},
	} {
		used.Store(0)
		if _, err := coordclient.New(t.Context(), srv.URL, opts...); err != nil {
			t.Fatal(err)
		}
		if _, same := client.Transport.(roundTripper); !same || client.Timeout != 3*time.Second || used.Load() != 1 {
			t.Errorf("transport %T, timeout %s, used %d times; want the supplied client, unchanged, used once", client.Transport, client.Timeout, used.Load())
		}
	}
}
