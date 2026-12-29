package coordclient_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/ParthMalhotra07/ReliefGrid/internal/coordclient"
	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// Every read carries the client's ringVersion; a 409 RING_VERSION_MISMATCH
// refreshes the ring and retries once under the new version. A second one is
// a retryable read error, never an unknown outcome or a not-found.
func TestEveryReadRefreshesOnARingMismatch(t *testing.T) {
	two := uint64(2)
	mismatch := internalapi.Error{Code: internalapi.RINGVERSIONMISMATCH, Retryable: true, RingVersion: &two}
	for name, read := range map[string]func(*coordclient.Client) error{
		"record":    func(c *coordclient.Client) error { _, err := c.ReadRecord(testCtx(t), "kv:a"); return err },
		"closure":   func(c *coordclient.Client) error { _, err := c.ReadClosure(testCtx(t), "res:s7", "a-1"); return err },
		"operation": func(c *coordclient.Client) error { _, err := c.Operation(testCtx(t), "kv:a", "op-1"); return err },
		"outbox": func(c *coordclient.Client) error {
			_, err := c.PendingOutbox(testCtx(t), store.OutboxQuery{Shard: 2, Limit: 10})
			return err
		},
		"scan": func(c *coordclient.Client) error {
			_, err := c.Scan(testCtx(t), store.ScanQuery{Kind: store.KindResource, Limit: 10})
			return err
		},
	} {
		for _, settles := range []bool{true, false} {
			f := newFake(t)
			c := newClient(t, f)
			f.mu.Lock()
			f.ring.RingVersion = 2
			f.mu.Unlock()
			answer := readAnswer(internalapi.ReadInfoConsistencyLinearizable)
			f.setAnswer(func(w http.ResponseWriter, r *http.Request, n int) {
				if n == 1 || !settles {
					writeJSON(w, http.StatusConflict, mismatch)
					return
				}
				answer(w, r, n)
			})
			err := read(c)
			var ce *coordclient.Error
			if settles && err != nil {
				t.Errorf("%s after a refresh: %v", name, err)
			}
			if !settles && (!errors.As(err, &ce) || ce.Code != internalapi.RINGVERSIONMISMATCH || !ce.Retryable ||
				errors.Is(err, store.ErrUnknownOutcome) || errors.Is(err, store.ErrNotFound)) {
				t.Errorf("%s refused twice: %v, want a retryable ring mismatch", name, err)
			}
			if n := len(f.requests()); n != 2 {
				t.Fatalf("%s: %d requests, want the first and one retry", name, n)
			}
			for i, want := range []string{"1", "2"} {
				if got := sentQuery(t, f, i).Get("ringVersion"); got != want {
					t.Errorf("%s request %d sent ringVersion %q, want %s", name, i, got, want)
				}
			}
		}
	}
}
