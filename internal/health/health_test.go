package health

import "testing"

func TestTrackerLifecycleAndThreshold(t *testing.T) {
	var events []Snapshot
	tr := NewTracker(DefaultFailureThreshold, func(s Snapshot) {
		events = append(events, s)
	})

	if tr.IsHealthy() {
		t.Fatal("tracker should start unhealthy before MarkStarted")
	}

	tr.MarkStarted()
	if !tr.IsHealthy() || tr.Snapshot().State != StateHealthy {
		t.Fatalf("expected healthy after MarkStarted, got %+v", tr.Snapshot())
	}

	// Single keepalive failure stays healthy (only consecutiveFailures changes when threshold not reached).
	tr.RecordKeepAliveFailure("timeout 1")
	if !tr.IsHealthy() || tr.Snapshot().State != StateHealthy {
		t.Fatalf("single keepalive failure should not degrade immediately: %+v", tr.Snapshot())
	}

	// Second consecutive failure degrades health.
	tr.RecordKeepAliveFailure("timeout 2")
	if tr.IsHealthy() || tr.Snapshot().State != StateDegraded || tr.Snapshot().Reason != "keepalive_failed" {
		t.Fatalf("second keepalive failure should degrade: %+v", tr.Snapshot())
	}

	// One success recovers health immediately.
	tr.RecordKeepAliveSuccess()
	if !tr.IsHealthy() || tr.Snapshot().State != StateHealthy || tr.Snapshot().ConsecutiveFailures != 0 {
		t.Fatalf("keepalive success should recover health: %+v", tr.Snapshot())
	}

	// Missing nodes degrades immediately without waiting for keepalive threshold.
	tr.SetNodesAvailable(false, "group-1")
	if tr.IsHealthy() || tr.Snapshot().State != StateDegraded || tr.Snapshot().Reason != "no_available_node" {
		t.Fatalf("missing nodes should degrade immediately: %+v", tr.Snapshot())
	}

	// Node recovery restores healthy state.
	tr.SetNodesAvailable(true, "117.144.94.228:441")
	if !tr.IsHealthy() || tr.Snapshot().State != StateHealthy {
		t.Fatalf("node recovery should restore healthy state: %+v", tr.Snapshot())
	}

	tr.MarkStopped()
	if tr.IsHealthy() || tr.Snapshot().State != StateStopped {
		t.Fatalf("MarkStopped should set stopped unhealthy state: %+v", tr.Snapshot())
	}

	if len(events) < 5 {
		t.Fatalf("expected multiple state transition callbacks, got %d", len(events))
	}
}
