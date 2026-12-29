package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"

	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// Refusal is an error this library decided on itself, for the caller to
// write: nothing a storage node answered.
type Refusal struct {
	Status int
	Error  internalapi.Error
}

func invalid(msg string) *Refusal {
	return &Refusal{Status: http.StatusBadRequest, Error: internalapi.Error{Code: internalapi.INVALID, Message: msg}}
}

// ScanResult is how a scan ended; exactly one field is set.
type ScanResult struct {
	Page     *internalapi.ScanResponse // the merged page, which may be partial
	Rejected *Answer                   // the 4xx every shard agreed on, to pass through unchanged
	Refusal  *Refusal
}

// ScanRequest is a scan whose query parameters have been checked.
type ScanRequest struct {
	req    Request
	query  store.ScanQuery
	cursor *string // nil on a first page
}

// ParseScan checks a scan's query parameters. The caller compares the
// request's ringVersion with its own ring next, and only then runs Scan,
// which checks the cursor.
func ParseScan(r Request) (*ScanRequest, *Refusal) {
	q, _ := url.ParseQuery(r.RawQuery) // as net/http does: malformed pairs are dropped
	switch store.Kind(q.Get("kind")) {
	case store.KindRequest, store.KindResource, store.KindKV:
	default:
		return nil, invalid("kind must be request, resource or kv")
	}
	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil || limit < 1 || limit > store.MaxScanLimit {
		return nil, invalid(fmt.Sprintf("limit is required, 1 to %d records per shard", store.MaxScanLimit))
	}
	switch q.Get("consistency") {
	case "", "strong", "linearizable", "stale":
	default:
		return nil, invalid("consistency must be strong, linearizable or stale")
	}
	if q.Has("after") {
		return nil, invalid("after is for storage nodes; page with cursor")
	}
	s := &ScanRequest{req: r, query: store.ScanQuery{Kind: store.Kind(q.Get("kind")), Type: store.ResourceType(q.Get("type")),
		Statuses: q["statuses"], GeohashPrefixes: q["geohashPrefixes"], Limit: limit}}
	if q.Has("cursor") {
		cur := q.Get("cursor")
		s.cursor = &cur
	}
	return s, nil
}

// Scan is scatter-gather: the caller's query goes unchanged to every
// shard's leader at once, and the answers are merged in shard order.
// A shard that fails (no leader within the budget, an error, a garbled
// answer) is listed in failedShards with partial=true; its records are
// missing, never reported as an empty shard (CONTRIBUTING.md, Invariants,
// 7). If no shard answers there is nothing to return: 503 NO_LEADER,
// retryable, unless every shard refused the query with the same 4xx, which
// is the caller's mistake and passes through unchanged.
//
// A shard whose page is full (it said hasMore, or returned exactly limit
// records) has hasMore in its position; one that returned more than limit
// records, or keys out of order, broke the contract and is a failed shard.
// The merged consistency is the weakest any shard used; a shard with no
// or an unknown mode counts as weaker than stale (see rank).
//
// Paging (S1.6): a cursor is split per shard, and each shard it lists is
// asked for keys after its own position; shards it does not list are
// exhausted and not asked. nextCursor carries every shard whose page was
// full (after its last key) and every shard that failed (at the position it
// had), so a failed shard resumes where it stopped. A cursor from another
// ring version is 409 RING_VERSION_MISMATCH; one that is malformed, names a
// shard the ring does not have, or came from other filters or another limit
// is 400 INVALID.
func (rt *Router) Scan(ctx context.Context, sc *ScanRequest) ScanResult {
	sq, limit := sc.query, sc.query.Limit
	var after map[int]string // nil on a first page: every shard from its first key
	asked := make([]int, rt.cfg.Ring.Shards())
	for s := range asked {
		asked[s] = s
	}
	if sc.cursor != nil {
		cur, refusal := rt.scanCursor(*sc.cursor, sq)
		if refusal != nil {
			return ScanResult{Refusal: refusal}
		}
		after = cur.After
		asked = slices.Sorted(maps.Keys(after))
	}

	answers := make([]ShardPage, rt.cfg.Ring.Shards())
	var wg sync.WaitGroup
	for _, s := range asked {
		wg.Go(func() { answers[s] = rt.ScanShard(ctx, shardRequest(sc.req, after, s), s, limit, after[s]) })
	}
	wg.Wait()

	out := internalapi.ScanResponse{RingVersion: rt.cfg.Ring.Version(), Records: []store.Record{}, Positions: []store.ShardPosition{}}
	var whys []string
	var failedShards []int
	merged := false // out.Consistency holds an answered shard's mode
	next := map[int]string{}
	for _, s := range asked {
		a := answers[s]
		if a.Resp == nil {
			failedShards = append(failedShards, s)
			whys = append(whys, fmt.Sprintf("shard %d: %s", s, a.Why))
			next[s] = after[s] // resume where it was
			continue
		}
		recs := a.Resp.Records
		out.Records = append(out.Records, recs...)
		pos := a.Resp.Positions[0]
		pos.HasMore = pos.HasMore || len(recs) >= limit
		if pos.HasMore {
			next[s] = recs[len(recs)-1].Key
		}
		out.Positions = append(out.Positions, pos)
		if !merged || rank(a.Resp.Consistency) < rank(out.Consistency) {
			out.Consistency = a.Resp.Consistency // the weakest read used
			merged = true
		}
	}
	if len(out.Positions) == 0 {
		if rej := agreedRejection(answers); rej != nil {
			return ScanResult{Rejected: rej}
		}
		return ScanResult{Refusal: &Refusal{Status: http.StatusServiceUnavailable, Error: internalapi.Error{Code: internalapi.NOLEADER,
			Message: "no shard answered the scan: " + fmt.Sprint(whys), Retryable: true}}}
	}
	if len(failedShards) > 0 {
		out.Partial, out.FailedShards = true, &failedShards
	}
	if len(next) > 0 {
		cur := store.EncodeScanCursor(store.ScanCursor{RingVersion: rt.cfg.Ring.Version(), Query: store.ScanQueryHash(sq), After: next})
		out.NextCursor = &cur
	}
	return ScanResult{Page: &out}
}

// scanCursor decodes and checks a caller's cursor for query q, returning a
// refusal if it cannot continue this scan on this ring.
func (rt *Router) scanCursor(s string, q store.ScanQuery) (store.ScanCursor, *Refusal) {
	cur, err := store.DecodeScanCursor(s)
	if err != nil {
		return store.ScanCursor{}, invalid("cursor: " + err.Error())
	}
	if have := rt.cfg.Ring.Version(); cur.RingVersion != have {
		return store.ScanCursor{}, &Refusal{Status: http.StatusConflict, Error: internalapi.Error{Code: internalapi.RINGVERSIONMISMATCH, Retryable: true, RingVersion: &have,
			Message: fmt.Sprintf("cursor was made under ring version %d, the coordinator has %d: restart the scan without a cursor", cur.RingVersion, have)}}
	}
	if cur.Query != store.ScanQueryHash(q) {
		return store.ScanCursor{}, invalid("cursor belongs to a scan with other filters or another limit")
	}
	for shard := range cur.After {
		if shard >= rt.cfg.Ring.Shards() {
			return store.ScanCursor{}, invalid(fmt.Sprintf("cursor names shard %d; the ring has %d", shard, rt.cfg.Ring.Shards()))
		}
	}
	return cur, nil
}

// shardRequest is r as one shard should see it: unchanged on a first page;
// on a cursor page the cursor is replaced by that shard's after.
func shardRequest(r Request, after map[int]string, shard int) Request {
	if after == nil {
		return r
	}
	q, _ := url.ParseQuery(r.RawQuery)
	q.Del("cursor")
	if k := after[shard]; k != "" {
		q.Set("after", k)
	}
	r.RawQuery = q.Encode()
	return r
}

// consistencyRank orders read modes from weakest: a local stale read, the
// §13 linearizable fence, then strong (through the log, M5).
var consistencyRank = map[internalapi.ScanResponseConsistency]int{
	internalapi.ScanResponseConsistencyStale:        0,
	internalapi.ScanResponseConsistencyLinearizable: 1,
	internalapi.ScanResponseConsistencyStrong:       2,
}

// rank is a mode's place in consistencyRank. A shard that did not say how it
// served its page (missing, empty or unknown) ranks below stale: it proves
// nothing, so the merged page carries its label, which every authoritative
// reader refuses, and a later shard's mode never masks it.
func rank(c internalapi.ScanResponseConsistency) int {
	if r, ok := consistencyRank[c]; ok {
		return r
	}
	return -1
}

// ShardPage is one shard's scan page, or why it failed. Rejected is set
// when the shard refused the query with a 4xx.
type ShardPage struct {
	Resp     *internalapi.ScanResponse
	Rejected *Answer
	Why      string
}

// agreedRejection returns the 4xx every shard answered with the same status
// and code, or nil.
func agreedRejection(answers []ShardPage) *Answer {
	var first *Answer
	var code internalapi.ErrorCode
	for _, a := range answers {
		if a.Rejected == nil {
			return nil
		}
		var e internalapi.Error
		_ = json.Unmarshal(a.Rejected.Body, &e)
		if first == nil {
			first, code = a.Rejected, e.Code
		} else if a.Rejected.Status != first.Status || e.Code != code {
			return nil
		}
	}
	return first
}

// ScanShard asks one shard's leader for keys after after; an answer without
// Resp is a failure, and Why says what failed. r is sent as a read with no
// body.
func (rt *Router) ScanShard(ctx context.Context, r Request, shard, limit int, after string) ShardPage {
	r.Body, r.Mutation = nil, false
	ans, _, why := rt.Forward(ctx, shard, r)
	if ans == nil {
		return ShardPage{Why: why}
	}
	if ans.Status != http.StatusOK {
		var e internalapi.Error
		_ = json.Unmarshal(ans.Body, &e)
		a := ShardPage{Why: fmt.Sprintf("%d %s %s", ans.Status, e.Code, e.Message)}
		if ans.Status >= 400 && ans.Status < 500 {
			a.Rejected = ans
		}
		return a
	}
	var resp internalapi.ScanResponse
	if err := json.Unmarshal(ans.Body, &resp); err != nil {
		return ShardPage{Why: "garbled answer: " + err.Error()}
	}
	if len(resp.Positions) != 1 || resp.Positions[0].Shard != shard || resp.Partial {
		return ShardPage{Why: fmt.Sprintf("answer is not one complete shard-%d page: positions %+v", shard, resp.Positions)}
	}
	if resp.Records == nil {
		return ShardPage{Why: "answer has no records list"}
	}
	if len(resp.Records) > limit {
		return ShardPage{Why: fmt.Sprintf("answer has %d records, over the limit %d", len(resp.Records), limit)}
	}
	if resp.Positions[0].HasMore && len(resp.Records) == 0 {
		return ShardPage{Why: "answer says hasMore with no records, so it gives no position to resume from"}
	}
	prev := after
	for _, rec := range resp.Records {
		if rec.Key <= prev {
			return ShardPage{Why: fmt.Sprintf("answer has %q after %q: not in key order past the cursor", rec.Key, prev)}
		}
		prev = rec.Key
	}
	return ShardPage{Resp: &resp}
}
