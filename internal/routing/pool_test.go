package routing_test

import (
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/ParthMalhotra07/ReliefGrid/internal/routing"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing/pooltest"
)

// Bursts of concurrent calls to one host reuse the pooled client's
// connections. http.DefaultTransport, the control, keeps only two idle per
// host, so the same bursts dial again every round.
func TestPooledClientReusesConnections(t *testing.T) {
	get := func(client *http.Client, url string) func() error {
		return func() error {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
			if err != nil {
				return err
			}
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			defer func() { _ = resp.Body.Close() }()
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				return err
			}
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("status %d", resp.StatusCode)
			}
			return nil
		}
	}
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })

	pooled := routing.NewPooledClient()
	t.Cleanup(pooled.CloseIdleConnections)
	srv := pooltest.NewServer(t, nil, ok)
	srv.ExpectReuse(t, get(pooled, srv.URL))

	plain := &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	t.Cleanup(plain.CloseIdleConnections)
	control := pooltest.NewServer(t, nil, ok)
	totals := control.Run(t, get(plain, control.URL))
	for i := 1; i < len(totals); i++ {
		if totals[i] <= totals[i-1] {
			t.Errorf("control: the default transport opened no connection in round %d (totals %v), so this test proves nothing", i+1, totals)
		}
	}
}

// The pool differs from http.DefaultTransport only in its idle limits, and
// never queues a call for a connection.
func TestPooledClientChangesOnlyTheIdleLimits(t *testing.T) {
	c := routing.NewPooledClient()
	got, ok := c.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T", c.Transport)
	}
	def := http.DefaultTransport.(*http.Transport)
	if got == def {
		t.Fatal("the pooled client shares http.DefaultTransport")
	}
	if got.MaxIdleConnsPerHost != 64 || got.MaxIdleConns != 0 || got.MaxConnsPerHost != 0 {
		t.Errorf("MaxIdleConnsPerHost %d, MaxIdleConns %d, MaxConnsPerHost %d; want 64, 0 and 0", got.MaxIdleConnsPerHost, got.MaxIdleConns, got.MaxConnsPerHost)
	}
	if c.Timeout != 0 || got.IdleConnTimeout != def.IdleConnTimeout || got.TLSHandshakeTimeout != def.TLSHandshakeTimeout ||
		got.ResponseHeaderTimeout != def.ResponseHeaderTimeout || got.ExpectContinueTimeout != def.ExpectContinueTimeout {
		t.Error("the pooled client changed a timeout")
	}
}
