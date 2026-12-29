// Package routing sends an internal data call to the leader of the shard that
// owns its key, and scatters a scan over every shard (contracts/internal.yaml,
// plan §14, §40). The coordinator serves its routes with it.
//
// It knows nothing of heartbeats, registration or metrics: a Table says which
// node to try next, and an Observer is told how each call ended.
//
// A mutation is forwarded byte for byte, so every retry carries the same
// operationId and payload. If any attempt may have been proposed and none
// returned a committed outcome, the outcome is reported as unknown, never as
// a rejection (CONTRIBUTING.md, Invariants, 5). A shard that could not be
// scanned is reported as failed, never as empty (Invariants, 7).
package routing

import (
	"errors"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
)

// MaxBody bounds a request or storage-node answer that is buffered.
const MaxBody = 4 << 20

// Forward outcomes: how one routed call ended.
const (
	OutcomeAnswered  = "answered"  // a node answered: a result, a rejection or a validation error
	OutcomeAllDown   = "all_down"  // every member DOWN by heartbeat age: failed fast
	OutcomeExhausted = "exhausted" // the budget ran out
	OutcomeMisrouted = "misrouted" // every member answered as another server
)

// Table is the caller's view of the storage nodes. Its methods are called
// between attempts, never during one, and must not block on the network.
type Table interface {
	// Pick returns the next target to try for shard, or one with no address
	// once every candidate's address is in tried.
	Pick(shard int, tried map[string]bool) Target
	// Hint learns a NOT_LEADER hint and returns the target to try next, or
	// one with no address if the hint cannot be followed.
	Hint(shard int, h internalapi.LeaderHint) Target
	// AllDown reports whether shard has members and every one is DOWN;
	// detail says why, for the error message ("no heartbeat for 5s").
	AllDown(shard int) (down bool, detail string)
}

// Observer is told what the router did. It must be safe for concurrent use.
type Observer interface {
	// ForwardEnded reports how one routed call ended (an Outcome constant)
	// and how many nodes it dialled.
	ForwardEnded(shard int, outcome string, attempts int)
	// HintFollowed reports one NOT_LEADER hint handed to the table.
	HintFollowed(shard int)
}

// Config configures a Router. Every field but TracerProvider is required.
type Config struct {
	Ring     *ring.Ring
	Table    Table
	Observer Observer
	Client   *http.Client
	// Budget bounds one routed call, all retries included.
	Budget time.Duration
	// AttemptTimeout bounds one attempt within it.
	AttemptTimeout time.Duration
	// TracerProvider records forward attempts (S4.4); nil uses the global
	// provider.
	TracerProvider trace.TracerProvider
}

// Router forwards calls to shard leaders. It is safe for concurrent use.
type Router struct {
	cfg Config
}

// New checks that cfg is complete.
func New(cfg Config) (*Router, error) {
	if cfg.Ring == nil || cfg.Table == nil || cfg.Observer == nil || cfg.Client == nil || cfg.Budget <= 0 || cfg.AttemptTimeout <= 0 {
		return nil, errors.New("routing: incomplete config")
	}
	return &Router{cfg: cfg}, nil
}

// Request is one call to forward. It is a plain value, not an inbound
// *http.Request, so a caller need not have one.
type Request struct {
	Method   string
	Path     string // escaped, from the leading slash
	RawQuery string
	Header   http.Header // hop-by-hop headers are dropped; may be nil
	Body     []byte
	Mutation bool // the call may change state, so a lost answer is unknown
}

// hopByHop headers are never copied between a caller and a storage node.
var hopByHop = []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Proxy-Connection",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length"}

// ForwardHeader is a copy of h without the hop-by-hop headers; never nil.
func ForwardHeader(h http.Header) http.Header {
	out := h.Clone()
	if out == nil { // a Request need not come from an inbound call
		out = http.Header{}
	}
	for _, k := range hopByHop {
		out.Del(k)
	}
	return out
}
