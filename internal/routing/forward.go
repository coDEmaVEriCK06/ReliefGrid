package routing

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ParthMalhotra07/ReliefGrid/internal/internalapi"
	"github.com/ParthMalhotra07/ReliefGrid/internal/obs"
)

// Backoff between rounds of attempts, once every candidate has been tried.
// Each wait is jittered over [backoff/2, backoff].
const (
	minBackoff = 20 * time.Millisecond
	maxBackoff = 200 * time.Millisecond
)

// jitter returns a random duration in [d/2, d], so concurrent calls to one
// shard do not retry in lockstep. The coordinator is outside the FSM, so
// randomness here does not touch determinism.
func jitter(d time.Duration) time.Duration { return d/2 + rand.N(d/2+1) }

// Target is an address to dial and the server that must answer there: a
// registered member's ServerID, a NOT_LEADER hint's serverId, or only the
// pod a hint named when it gave no serverId.
type Target struct {
	Addr     string
	ServerID string // podName/incarnation; "" if only the pod is known
	Pod      string
}

// errWrongShard marks an answer from a node of another shard: it cannot
// have proposed anything in this one.
var errWrongShard = errors.New("answered as another shard")

// verify checks that an answer came from t and shard (issue #46): an
// address is not an identity, since a freed port or a reused pod IP can be
// answered by another process. errWrongShard means nothing was proposed
// here; any other error is an answer from an unknown server of this shard,
// or one that did not say who it is, which may have proposed.
func verify(h http.Header, t Target, shard int) error {
	sid, sh := h.Get(internalapi.HeaderServerID), h.Get(internalapi.HeaderShard)
	if sid == "" || sh == "" {
		return errors.New("answer has no server identity")
	}
	got, err := strconv.Atoi(sh)
	if err != nil {
		return fmt.Errorf("answer names shard %q", sh)
	}
	if got != shard {
		return fmt.Errorf("%w %d", errWrongShard, got)
	}
	pod, _, ok := strings.Cut(sid, "/")
	if !ok || t.ServerID != "" && sid != t.ServerID || pod != t.Pod {
		return fmt.Errorf("answered as %s, want %s", sid, cmp.Or(t.ServerID, t.Pod))
	}
	return nil
}

// Answer is a storage node's response, buffered.
type Answer struct {
	Status int
	Header http.Header
	Body   []byte
}

// Forward sends r to shard's leader within the budget and
// returns the first answer that is not a routing failure: a committed
// outcome, a rejection, a validation error or the node's own
// RING_VERSION_MISMATCH. It follows NOT_LEADER hints, then the shard's
// members (UP, then SUSPECT, then DOWN), in rounds with backoff. An answer
// that does not name the server dialled is a failed attempt (verify), and
// that address is not dialled again: once every candidate has answered as
// another server the call ends without waiting out the budget.
//
// With no answer it returns unknown=true if r is a mutation and any attempt
// may have been proposed: headers were written and then the connection
// failed, timed out, the node answered OUTCOME_UNKNOWN or another 5xx, or
// an answer came from an unverified server of this shard.
// That stays true whatever later attempts say (CONTRIBUTING.md,
// Invariants, 5): a later 4xx without a committed Result was refused before
// proposing and does not settle the earlier attempt, so it ends the call at
// once but is not returned (issue #162). A 2xx, or a 4xx carrying a Result
// (only a committed FSM apply, or its replay for a duplicate operationId,
// attaches one), is the operation's committed outcome and is returned.
// A read is never unknown.
//
// A shard whose every registered member is DOWN by heartbeat age fails at
// once, at the start or between rounds, instead of waiting out the budget;
// one member UP or SUSPECT keeps the full budget. A shard with no
// registered member (a restarted coordinator) waits for registrations.
func (rt *Router) Forward(ctx context.Context, shard int, r Request) (ans *Answer, unknown bool, why string) {
	ctx, cancel := context.WithTimeout(ctx, rt.cfg.Budget)
	defer cancel()
	why = "no storage node registered"
	tried := map[string]bool{} // by address
	wrong := map[string]bool{} // addresses that answered as another server: not dialled again
	var next Target            // a NOT_LEADER hint to follow first
	backoff := minBackoff
	n := 0                      // attempts made
	outcome := OutcomeExhausted // how the call ended, for the observer
	defer func() { rt.cfg.Observer.ForwardEnded(shard, outcome, n) }()
	if down, detail := rt.cfg.Table.AllDown(shard); down {
		outcome = OutcomeAllDown
		return nil, false, fmt.Sprintf("every member of shard %d is DOWN (%s)", shard, detail)
	}
	for ctx.Err() == nil {
		t, hinted := next, next.Addr != ""
		next = Target{}
		if t.Addr == "" || tried[t.Addr] {
			t, hinted = rt.cfg.Table.Pick(shard, tried), false
		}
		if t.Addr == "" { // every candidate tried this round
			clear(tried)
			maps.Copy(tried, wrong)
			if len(wrong) > 0 && rt.cfg.Table.Pick(shard, tried).Addr == "" {
				outcome = OutcomeMisrouted
				return nil, unknown, fmt.Sprintf("every member of shard %d answered as another server (last: %s)", shard, why)
			}
			select {
			case <-ctx.Done():
			case <-time.After(jitter(backoff)):
			}
			backoff = min(2*backoff, maxBackoff)
			if down, _ := rt.cfg.Table.AllDown(shard); down {
				outcome = OutcomeAllDown
				return nil, unknown, fmt.Sprintf("every member of shard %d is DOWN (last: %s)", shard, why)
			}
			continue
		}
		addr := t.Addr
		tried[addr] = true

		n++
		a, sent, err := rt.attempt(ctx, attemptInfo{shard: shard, n: n, t: t, hinted: hinted}, r)
		if err != nil {
			unknown = unknown || r.Mutation && sent
			why = fmt.Sprintf("%s: %v", addr, err)
			continue
		}
		if err := verify(a.Header, t, shard); err != nil {
			slog.Warn("discarding an answer from an unexpected server", "addr", addr, "shard", shard, "status", a.Status, "err", err)
			unknown = unknown || r.Mutation && !errors.Is(err, errWrongShard)
			wrong[addr] = true
			why = fmt.Sprintf("%s: %v", addr, err)
			continue
		}
		// Only a verified, structured pre-handler refusal is definite for this
		// attempt. It cannot resolve an earlier proposal's unknown outcome.
		if a.Status == http.StatusUnauthorized {
			var e internalapi.Error
			if json.Unmarshal(a.Body, &e) == nil && e.Code == internalapi.UNAUTHORIZED && e.Result == nil && !e.OutcomeUnknown {
				if unknown {
					return nil, true, "authentication refused after an unresolved attempt; retry the same operationId"
				}
				outcome = OutcomeAnswered
				return a, false, ""
			}
			unknown = unknown || r.Mutation
			return nil, unknown, "unrecognized authentication response"
		}
		if a.Status >= 400 && a.Status < 500 && unknown {
			// A refusal before proposing says nothing about an earlier
			// attempt that may have been proposed: keep the unknown, so the
			// caller retries the same operationId (issue #162). A committed
			// rejection carries its Result and settles the operation.
			var e internalapi.Error
			if json.Unmarshal(a.Body, &e) != nil || e.Result == nil {
				outcome = OutcomeAnswered
				return nil, true, fmt.Sprintf("%s: %d %s after an attempt with an unknown outcome; retry the same operationId", addr, a.Status, e.Code)
			}

		}
		if a.Status < 500 {
			outcome = OutcomeAnswered
			return a, false, ""
		}
		var e internalapi.Error
		_ = json.Unmarshal(a.Body, &e)
		why = fmt.Sprintf("%s: %d %s %s", addr, a.Status, e.Code, e.Message)
		switch e.Code {
		case internalapi.NOTLEADER:
			if e.LeaderHint != nil {
				next = rt.cfg.Table.Hint(shard, *e.LeaderHint)
				rt.cfg.Observer.HintFollowed(shard)
			}
		case internalapi.NOLEADER, internalapi.STORAGEUNAVAILABLE:
			// Never proposed: try elsewhere.
		default: // OUTCOME_UNKNOWN, or a 5xx with no known code
			unknown = unknown || r.Mutation
		}
	}
	return nil, unknown, why
}

// attemptInfo describes one forward for its span.
type attemptInfo struct {
	shard  int
	n      int    // 1-based attempt number within the routed call
	t      Target // where it goes
	hinted bool   // t came from a NOT_LEADER hint
}

// attempt sends one forward, bounded by AttemptTimeout. sent reports
// whether the request headers were written: if not, the node cannot have
// proposed anything. Each attempt is a coordinator.forward client span
// (S4.4) whose context the storage node receives as traceparent.
func (rt *Router) attempt(ctx context.Context, at attemptInfo, r Request) (a *Answer, sent bool, err error) {
	addr := at.t.Addr
	attrs := []attribute.KeyValue{attribute.Int("reliefgrid.shard", at.shard), attribute.Int("coordinator.attempt", at.n),
		attribute.String("server.address", addr), attribute.String("http.request.method", r.Method)}
	if at.hinted {
		attrs = append(attrs, attribute.String("coordinator.leader_hint", cmp.Or(at.t.Pod, addr)))
	}
	ctx, span := obs.Tracer(rt.cfg.TracerProvider).Start(ctx, "coordinator.forward",
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		} else {
			span.SetAttributes(attribute.Int("http.response.status_code", a.Status))
			if a.Status >= 500 {
				span.SetStatus(codes.Error, http.StatusText(a.Status))
			}
		}
		span.End()
	}()
	ctx, cancel := context.WithTimeout(ctx, rt.cfg.AttemptTimeout)
	defer cancel()
	var wrote atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteHeaders: func() { wrote.Store(true) }})
	u := "http://" + addr + r.Path
	if r.RawQuery != "" {
		u += "?" + r.RawQuery
	}
	var rd io.Reader = http.NoBody
	if len(r.Body) > 0 {
		rd = bytes.NewReader(r.Body)
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, u, rd)
	if err != nil {
		return nil, false, err
	}
	req.Header = ForwardHeader(r.Header)
	obs.InjectHTTP(ctx, req.Header)
	resp, err := rt.cfg.Client.Do(req)
	if err != nil {
		return nil, wrote.Load(), err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxBody))
	if err != nil {
		return nil, true, fmt.Errorf("read answer: %w", err)
	}
	return &Answer{Status: resp.StatusCode, Header: resp.Header, Body: b}, true, nil
}
