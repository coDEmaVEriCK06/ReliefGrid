package coordinator

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/routing"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// keyFunc extracts the routing key of a request; ok=false means it has none.
type keyFunc func(r *http.Request) (key string, ok bool)

func pathKey(r *http.Request) (string, bool)     { return r.PathValue("key"), true }
func requestKey(r *http.Request) (string, bool)  { return store.RequestKey(r.PathValue("id")), true }
func resourceKey(r *http.Request) (string, bool) { return store.ResourceKey(r.PathValue("id")), true }
func queryKey(r *http.Request) (string, bool) {
	k := r.URL.Query().Get("key")
	return k, k != ""
}

// byKey routes a request to the shard owning its key.
func (c *Coordinator) byKey(key keyFunc, mutation bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		k, ok := key(r)
		if !ok {
			writeError(w, http.StatusBadRequest, internalapi.INVALID, "key is required")
			return
		}
		shard, err := c.ring.Owner(k)
		if err != nil {
			writeError(w, http.StatusBadRequest, internalapi.INVALID, err.Error())
			return
		}
		c.routed(w, r, shard, mutation)
	}
}

// byShard routes an outbox request to the shard in ?shard=.
func (c *Coordinator) byShard(mutation bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		shard, err := strconv.Atoi(r.URL.Query().Get("shard"))
		if err != nil || shard < 0 || shard >= c.ring.Shards() {
			writeError(w, http.StatusBadRequest, internalapi.INVALID, fmt.Sprintf("shard must be 0 to %d", c.ring.Shards()-1))
			return
		}
		c.routed(w, r, shard, mutation)
	}
}

// routed checks the caller's ringVersion, forwards r to shard's leader and
// writes the leader's answer unchanged, or the coordinator's 503.
func (c *Coordinator) routed(w http.ResponseWriter, r *http.Request, shard int, mutation bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, routing.MaxBody))
	if err != nil {
		writeError(w, http.StatusBadRequest, internalapi.INVALID, "body: "+err.Error())
		return
	}
	if !c.checkRing(w, r, body) {
		return
	}
	ans, unknown, why := c.router.Forward(r.Context(), shard, routing.Request{Method: r.Method, Path: r.URL.EscapedPath(),
		RawQuery: r.URL.RawQuery, Header: r.Header, Body: body, Mutation: mutation})
	if ans == nil {
		slog.Warn("routing budget exhausted", "method", r.Method, "path", r.URL.Path, "shard", shard, "unknown", unknown, "last", why)
		writeUnavailable(w, unknown, fmt.Sprintf("shard %d: no leader answered within %s (last: %s)", shard, c.cfg.Budget, why))
		return
	}
	h := w.Header()
	for k, v := range routing.ForwardHeader(ans.Header) {
		h[k] = v
	}
	w.WriteHeader(ans.Status)
	if _, err := w.Write(ans.Body); err != nil {
		slog.Debug("write forwarded answer", "err", err)
	}
}

// checkRing refuses a request whose ringVersion (query, or a JSON body's
// ringVersion) is not the coordinator's, before anything is forwarded.
func (c *Coordinator) checkRing(w http.ResponseWriter, r *http.Request, body []byte) bool {
	var got *uint64
	if v := r.URL.Query().Get("ringVersion"); v != "" {
		rv, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, internalapi.INVALID, "ringVersion must be an unsigned integer")
			return false
		}
		got = &rv
	}
	if len(bytes.TrimSpace(body)) > 0 {
		var b struct {
			RingVersion *uint64 `json:"ringVersion"`
		}
		if err := json.Unmarshal(body, &b); err != nil {
			writeError(w, http.StatusBadRequest, internalapi.INVALID, "body is not a JSON command: "+err.Error())
			return false
		}
		if b.RingVersion != nil {
			got = b.RingVersion
		}
	}
	if got != nil && *got != c.ring.Version() {
		writeRingMismatch(w, c.ring.Version(), *got)
		return false
	}
	return true
}

// table is the coordinator's node table as the routing library sees it. Each
// method takes and releases c.mu itself, so the lock is never held while the
// library is on the network.
type table Coordinator

func (t *table) Pick(shard int, tried map[string]bool) routing.Target {
	return (*Coordinator)(t).pick(shard, tried)
}

func (t *table) Hint(shard int, h internalapi.LeaderHint) routing.Target {
	return (*Coordinator)(t).hint(shard, h)
}

func (t *table) AllDown(shard int) (down bool, detail string) {
	c := (*Coordinator)(t)
	return c.allDown(shard), fmt.Sprintf("no heartbeat for %s", c.cfg.DownAfter)
}

// pick returns the next target to try for shard, or one with no address
// once every candidate is in tried: the believed leader unless it is DOWN,
// then the members UP before SUSPECT before DOWN.
func (c *Coordinator) pick(shard int, tried map[string]bool) routing.Target {
	now := c.cfg.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	leaderID, leaderAddr, hasLeader := c.resolve(shard)
	members := c.members(shard)
	if hasLeader && !tried[leaderAddr] {
		down, unadmitted := false, false
		for _, m := range members {
			if m.reg.Address == leaderAddr {
				down, unadmitted = c.state(m, now) == internalapi.DOWN, !c.admitted(m)
			}
		}
		if !down && !unadmitted {
			l := c.leaders[shard]
			return routing.Target{Addr: leaderAddr, ServerID: cmp.Or(l.hintID, leaderID), Pod: l.pod}
		}
	}
	for _, want := range []internalapi.NodeState{internalapi.UP, internalapi.SUSPECT, internalapi.DOWN} {
		for _, m := range members {
			if !tried[m.reg.Address] && c.state(m, now) == want && c.voter(m) {
				return routing.Target{Addr: m.reg.Address, ServerID: m.serverID(), Pod: m.reg.NodeId}
			}
		}
	}
	return routing.Target{}
}

// hint learns a NOT_LEADER hint and returns the target to try next: the
// hinted pod as registered, else the hint's address. The answer must come
// from the hint's serverId, which Raft reports and so outranks the
// registration; a hint without one (or with one for another pod) accepts
// any incarnation of the pod. A hint may name a pod that has not registered
// yet (it just became leader of a restarted coordinator's table). A hint
// with no pod is not followed.
func (c *Coordinator) hint(shard int, h internalapi.LeaderHint) routing.Target {
	if h.NodeId == "" {
		return routing.Target{}
	}
	var hintID string
	if h.ServerId != nil && strings.HasPrefix(*h.ServerId, h.NodeId+"/") {
		hintID = *h.ServerId
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	term := c.leaders[shard].term
	if h.Term != nil {
		term = *h.Term
	}
	c.learn(shard, term, leader{pod: h.NodeId, addr: h.Address, hintID: hintID})
	if m := c.nodes[h.NodeId]; m != nil && m.reg.ShardId == shard {
		return routing.Target{Addr: m.reg.Address, ServerID: cmp.Or(hintID, m.serverID()), Pod: m.reg.NodeId}
	}
	return routing.Target{Addr: h.Address, ServerID: hintID, Pod: h.NodeId}
}

// allDown reports whether shard has registered members and every one is
// DOWN.
func (c *Coordinator) allDown(shard int) bool {
	now := c.cfg.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	members := c.members(shard)
	for _, m := range members {
		if c.state(m, now) != internalapi.DOWN {
			return false
		}
	}
	return len(members) > 0
}
