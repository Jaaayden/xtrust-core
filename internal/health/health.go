package health

import "sync"

const (
	DefaultFailureThreshold = 2

	StateStarting = "starting"
	StateHealthy  = "healthy"
	StateDegraded = "degraded"
	StateStopped  = "stopped"
)

// Snapshot describes the tunnel's current health state.
type Snapshot struct {
	Healthy             bool
	State               string
	Reason              string
	Detail              string
	ConsecutiveFailures int
}

// Tracker aggregates startup, node-availability, and keepalive health signals.
type Tracker struct {
	mu                  sync.Mutex
	failureThreshold    int
	started             bool
	nodesAvailable      bool
	consecutiveFailures int
	lastReason          string
	lastDetail          string
	snapshot            Snapshot
	onChange            func(Snapshot)
}

// NewTracker creates a health tracker starting in StateStarting.
func NewTracker(failureThreshold int, onChange func(Snapshot)) *Tracker {
	if failureThreshold <= 0 {
		failureThreshold = DefaultFailureThreshold
	}
	return &Tracker{
		failureThreshold: failureThreshold,
		nodesAvailable:   true,
		snapshot: Snapshot{
			Healthy: false,
			State:   StateStarting,
			Reason:  "initializing",
		},
		onChange: onChange,
	}
}

// MarkStarted marks the VPN client ready and transitions to healthy (or degraded if nodes are missing).
func (t *Tracker) MarkStarted() {
	t.update(func() {
		t.started = true
		if t.nodesAvailable {
			t.lastReason = "started"
			t.lastDetail = ""
		} else {
			t.lastReason = "no_available_node"
		}
	})
}

// MarkStopped marks the VPN client stopped and immediately unhealthy.
func (t *Tracker) MarkStopped() {
	t.update(func() {
		t.started = false
		t.lastReason = "stopped"
		t.lastDetail = ""
	})
}

// SetNodesAvailable updates whether at least one tunnel node is available.
func (t *Tracker) SetNodesAvailable(available bool, detail string) {
	t.update(func() {
		t.nodesAvailable = available
		if !available {
			t.lastReason = "no_available_node"
			t.lastDetail = detail
		} else if t.lastReason == "no_available_node" {
			t.lastReason = "nodes_recovered"
			t.lastDetail = detail
		}
	})
}

// RecordKeepAliveSuccess resets consecutive failures and recovers healthy state when nodes exist.
func (t *Tracker) RecordKeepAliveSuccess() {
	t.update(func() {
		t.consecutiveFailures = 0
		if t.nodesAvailable {
			t.lastReason = "keepalive_ok"
			t.lastDetail = ""
		}
	})
}

// RecordKeepAliveFailure increments consecutive failures and degrades once threshold is met.
func (t *Tracker) RecordKeepAliveFailure(detail string) {
	t.update(func() {
		t.consecutiveFailures++
		t.lastDetail = detail
		if t.consecutiveFailures >= t.failureThreshold {
			t.lastReason = "keepalive_failed"
		}
	})
}

// IsHealthy reports whether the tunnel is currently healthy.
func (t *Tracker) IsHealthy() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.snapshot.Healthy
}

// Snapshot returns a copy of the current health snapshot.
func (t *Tracker) Snapshot() Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.snapshot
}

func (t *Tracker) update(mutate func()) {
	var (
		changed  bool
		snapshot Snapshot
		cb       func(Snapshot)
	)

	t.mu.Lock()
	mutate()
	next := t.computeSnapshotLocked()
	if next != t.snapshot {
		t.snapshot = next
		changed = true
		snapshot = next
		cb = t.onChange
	}
	t.mu.Unlock()

	if changed && cb != nil {
		cb(snapshot)
	}
}

func (t *Tracker) computeSnapshotLocked() Snapshot {
	if !t.started {
		state := StateStarting
		if t.lastReason == "stopped" {
			state = StateStopped
		}
		return Snapshot{
			Healthy:             false,
			State:               state,
			Reason:              t.lastReason,
			Detail:              t.lastDetail,
			ConsecutiveFailures: t.consecutiveFailures,
		}
	}

	if !t.nodesAvailable {
		return Snapshot{
			Healthy:             false,
			State:               StateDegraded,
			Reason:              "no_available_node",
			Detail:              t.lastDetail,
			ConsecutiveFailures: t.consecutiveFailures,
		}
	}

	if t.consecutiveFailures >= t.failureThreshold {
		return Snapshot{
			Healthy:             false,
			State:               StateDegraded,
			Reason:              "keepalive_failed",
			Detail:              t.lastDetail,
			ConsecutiveFailures: t.consecutiveFailures,
		}
	}

	reason := t.lastReason
	if reason == "" {
		reason = "healthy"
	}
	return Snapshot{
		Healthy:             true,
		State:               StateHealthy,
		Reason:              reason,
		Detail:              "",
		ConsecutiveFailures: t.consecutiveFailures,
	}
}
