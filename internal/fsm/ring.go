package fsm

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ParthMalhotra07/ReliefGrid/internal/ring"
	"github.com/ParthMalhotra07/ReliefGrid/internal/store"
)

// The installed ring (P2.2) is replicated state: one meta row, written only
// by InstallRing. While it is absent nothing here has any effect. Once it is
// present, every data command and every ReadTx is checked against it in the
// SQLite transaction that applies or reads, so a caller with a retired ring
// can neither write to nor read from a shard that no longer owns the key.

// metaRing is the meta key of the installed ring.
const metaRing = "ring"

// RingState is the installed ring as stored: the meta row is its JSON.
type RingState struct {
	Version uint64 `json:"version"`
	// AcceptFrom is the oldest caller version still accepted.
	AcceptFrom     uint64 `json:"acceptFrom"`
	Shards         int    `json:"shards"`
	VNodesPerShard int    `json:"vnodesPerShard"`
	Checksum       string `json:"checksum"`
	// Shard is the shard this group serves. It may be outside the ring
	// (Shard >= Shards): it then owns no key.
	Shard int `json:"shard"`
}

// InstallRing makes a ring the shard's installed ring. It has no operationId
// and stores no operation result: it is idempotent by version.
type InstallRing RingState

// InstalledRing is a RingState with its token map. It is immutable.
type InstalledRing struct {
	RingState
	ring *ring.Ring
	raw  string // the meta row
}

// Owns reports whether this shard owns key. A key that cannot be routed is
// owned by no shard.
func (r *InstalledRing) Owns(key string) bool {
	owner, err := r.ring.Owner(key)
	return err == nil && owner == r.Shard
}

// newInstalledRing checks s and builds its token map.
func newInstalledRing(s RingState) (*InstalledRing, error) {
	if s.AcceptFrom < 1 || s.AcceptFrom > s.Version {
		return nil, fmt.Errorf("acceptFrom %d must be 1 to version %d", s.AcceptFrom, s.Version)
	}
	r, err := ring.New(ring.Config{RingVersion: s.Version, Hash: ring.HashXXHash64, Shards: s.Shards,
		VNodesPerShard: s.VNodesPerShard, Checksum: s.Checksum})
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	return &InstalledRing{RingState: s, ring: r, raw: string(raw)}, nil
}

// parseRing reads a meta row back, accepting only what InstallRing writes.
func parseRing(raw string) (*InstalledRing, error) {
	var s RingState
	if err := strict([]byte(raw), &s); err != nil {
		return nil, fmt.Errorf("ring row %q: %w", raw, err)
	}
	r, err := newInstalledRing(s)
	if err != nil {
		return nil, fmt.Errorf("ring row %q: %w", raw, err)
	}
	if r.raw != raw {
		return nil, fmt.Errorf("ring row %q is not canonical", raw)
	}
	return r, nil
}

// readRing reads the installed ring from q; nil if there is none. known
// saves rebuilding the token map when the row is still the one it came from.
func readRing(ctx context.Context, q querier, known *InstalledRing) (*InstalledRing, error) {
	var raw string
	err := q.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = ?`, metaRing).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("fsm: read ring: %w", err)
	}
	if known != nil && known.raw == raw {
		return known, nil
	}
	r, err := parseRing(raw)
	if err != nil {
		return nil, fmt.Errorf("fsm: %w", err)
	}
	return r, nil
}

// RingRefusedError: the installed ring does not allow the caller's version,
// or this shard does not own the key. Nothing was read or changed. For a
// command it is decided by the committed log, the same on every replica, but
// it is not the operation's outcome: nothing is stored under its
// operationId, and the same command may be sent again. It is never an
// infrastructure failure.
type RingRefusedError struct {
	Caller     uint64 // the caller's version; 0 if it sent none
	AcceptFrom uint64
	Installed  uint64
	// NotOwner: the version was accepted, but this shard does not own Key.
	NotOwner bool
	Key      string
	Shard    int
}

func (e *RingRefusedError) Error() string {
	switch {
	case e.NotOwner:
		return fmt.Sprintf("fsm: shard %d does not own key %q under ring version %d (caller has %d)", e.Shard, e.Key, e.Installed, e.Caller)
	case e.Caller == 0:
		return fmt.Sprintf("fsm: no caller ring version; versions %d to %d are accepted", e.AcceptFrom, e.Installed)
	}
	return fmt.Sprintf("fsm: caller ring version %d; versions %d to %d are accepted", e.Caller, e.AcceptFrom, e.Installed)
}

// check applies the ring rule: the version first, then for a keyed command
// or read that this shard owns key under the installed ring, whichever
// accepted version the caller has.
func (r *InstalledRing) check(version uint64, key string, keyed bool) error {
	e := &RingRefusedError{Caller: version, AcceptFrom: r.AcceptFrom, Installed: r.Version, Key: key, Shard: r.Shard}
	if version < r.AcceptFrom || version > r.Version {
		return e
	}
	if keyed && !r.Owns(key) {
		e.NotOwner = true
		return e
	}
	return nil
}

// commandKey is the key a data command acts on; keyed is false for a command
// that has none.
func commandKey(body any) (key string, keyed bool, err error) {
	switch c := body.(type) {
	case *store.CreateEntity:
		return c.Key, true, nil
	case *store.CompareAndSet:
		return c.Key, true, nil
	case *store.TransitionRequest:
		return c.Key, true, nil
	case *store.AgeRequest:
		return c.Key, true, nil
	case *store.RetryWorkflow:
		return c.Key, true, nil
	case *store.TransitionResource:
		return c.Key, true, nil
	case *store.TryClaim:
		return c.ResourceKey, true, nil
	case *store.CloseAttempt:
		return c.ResourceKey, true, nil
	case *store.MarkOutboxPublished:
		return "", false, nil
	}
	return "", false, fmt.Errorf("no ring rule for %T", body)
}

// checkRing refuses a data command the installed ring does not allow.
func (t *txn) checkRing(cmd command) error {
	if t.ring == nil {
		return nil
	}
	key, keyed, err := commandKey(cmd.body)
	if err != nil {
		return err
	}
	return t.ring.check(cmd.ringVersion, key, keyed)
}

// installRing applies InstallRing. A refusal is a committed outcome with a
// reason, and changes nothing. AcceptFrom never goes down, so a version once
// retired stays retired and a lagging replica's acceptFrom is a lower bound.
func (t *txn) installRing(c *InstallRing) (store.Result, error) {
	next := RingState(*c)
	if cur := t.ring; cur != nil {
		switch {
		case next == cur.RingState:
			return result(store.OutcomeOK, "", 0), nil
		case next.Version == cur.Version:
			return reject(store.OutcomeDomainConflict, "", 0, "ring version %d is installed with other fields", cur.Version), nil
		case next.Version < cur.Version:
			return reject(store.OutcomeDomainConflict, "", 0, "ring version %d is older than the installed %d", next.Version, cur.Version), nil
		case next.Shard != cur.Shard:
			return reject(store.OutcomeDomainConflict, "", 0, "ring is for shard %d, this is shard %d", next.Shard, cur.Shard), nil
		case next.AcceptFrom < cur.AcceptFrom:
			return reject(store.OutcomeDomainConflict, "", 0, "acceptFrom %d is below the installed %d", next.AcceptFrom, cur.AcceptFrom), nil
		}
	}
	r, err := newInstalledRing(next)
	if err != nil {
		return invalid("", "%s", err.Error()), nil
	}
	if _, err := t.tx.ExecContext(t.ctx, `INSERT OR REPLACE INTO meta (k, v) VALUES (?, ?)`, metaRing, r.raw); err != nil {
		return store.Result{}, fmt.Errorf("write ring: %w", err)
	}
	t.installed = r
	return result(store.OutcomeOK, "", 0), nil
}

// Ring is the installed ring as of the last committed entry; nil if none.
func (f *FSM) Ring() *InstalledRing { return f.ring.Load() }

// ReadCheck is what a checked read is judged by: the caller's ring version
// (0: none sent) and, for a read of one key, that key.
type ReadCheck struct {
	RingVersion uint64
	Key         string // "" for a read of no single key
}

// beforeReadTx and afterReadRing, tests only, run in ReadTx before its
// transaction begins and after it has read the ring row.
var beforeReadTx, afterReadRing func()

// ReadTx runs fn in one read transaction whose first statement reads the
// ring row. If a ring is installed, c must satisfy the rule a write would
// (*RingRefusedError otherwise, and fn does not run). Because that row and
// everything fn reads are one SQLite snapshot, fn never sees data newer than
// the ring it was checked against. version is that ring's; 0 if none is
// installed, and then nothing is checked.
func (f *FSM) ReadTx(ctx context.Context, c ReadCheck, fn func(context.Context, View) error) (version uint64, err error) {
	if beforeReadTx != nil {
		beforeReadTx()
	}
	tx, err := f.rdb.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("fsm: read: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // read only: nothing to commit
	r, err := readRing(ctx, tx, f.ring.Load())
	if err != nil {
		return 0, err
	}
	if afterReadRing != nil {
		afterReadRing()
	}
	if r != nil {
		version = r.Version
		if err := r.check(c.RingVersion, c.Key, c.Key != ""); err != nil {
			return version, err
		}
	}
	return version, fn(ctx, View{tx})
}
