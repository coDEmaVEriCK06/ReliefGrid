package audit_test

import (
	"strings"
	"testing"

	"github.com/ParthMalhotra07/ReliefGrid/internal/fsm"
	"github.com/ParthMalhotra07/ReliefGrid/internal/storagenode/audit"
	"github.com/ParthMalhotra07/ReliefGrid/internal/storagenode/audit/audittest"
)

func ringState(version uint64) *fsm.RingState {
	return &fsm.RingState{Version: version, AcceptFrom: version, Shards: 3, VNodesPerShard: 128, Checksum: "sha256:x", Shard: 1}
}

// Replicas with the same installed ring are comparable whatever their ring
// files say, and the report names the ring.
func TestAuditEqualUnderAnInstalledRing(t *testing.T) {
	c := audittest.NewCluster(t, 20, "pod-0", "pod-1", "pod-2")
	for _, p := range c.Pods {
		p.Ring = ringState(2)
	}
	c.Pods[1].RingVersion = 7 // a file still to be rolled
	r := run(t, c)
	if r.Verdict != audit.Equal || r.Pods[1].Ring == nil || r.Pods[1].Ring.Version != 2 || r.Pods[1].RingVersion != 2 {
		t.Fatalf("report %s (%s) pods %+v, want equal at ring 2", r.Verdict, r.Error, r.Pods)
	}
}

// A replica that has not applied the latest InstallRing yet is behind, not
// incomparable: the audit waits for it.
func TestAuditWaitsForAReplicaBehindInstallRing(t *testing.T) {
	for name, old := range map[string]*fsm.RingState{"older ring": ringState(1), "no ring": nil} {
		t.Run(name, func(t *testing.T) {
			c := audittest.NewCluster(t, 20, "pod-0", "pod-1", "pod-2")
			for _, p := range c.Pods {
				p.Ring = ringState(2)
			}
			c.Pods[2].Ring, c.Pods[2].AppliedIndex = old, 8
			polls := 0
			c.OnStatus = func(_ *audittest.Cluster, p *audittest.Pod) {
				if p.Name != "pod-2" {
					return
				}
				if polls++; polls == 3 {
					p.Ring, p.AppliedIndex = ringState(2), 9
				}
			}
			if r := run(t, c); r.Verdict != audit.Equal || r.AppliedIndex != 9 {
				t.Fatalf("report %s at %d (%s), want equal at 9", r.Verdict, r.AppliedIndex, r.Error)
			}
		})
	}
}

// Different installed rings at one applied index are a divergence, though
// every row is equal: the ring is replicated state.
func TestAuditReportsDifferentRingsAtOneIndex(t *testing.T) {
	other := ringState(2)
	other.AcceptFrom = 1
	for name, odd := range map[string]*fsm.RingState{"other acceptFrom": other, "older version": ringState(1), "no ring": nil} {
		t.Run(name, func(t *testing.T) {
			c := audittest.NewCluster(t, 20, "pod-0", "pod-1", "pod-2")
			for _, p := range c.Pods {
				p.Ring = ringState(2)
			}
			c.Pods[1].Ring = odd
			r := run(t, c)
			if r.Verdict != audit.Divergent || r.Verdict.ExitCode() != 1 || r.Tables != nil || !strings.Contains(strings.Join(r.Notes, "\n"), "pod-1") {
				t.Fatalf("report %s (%s) notes %q, want divergent, naming pod-1's ring", r.Verdict, r.Error, r.Notes)
			}
		})
	}
}
