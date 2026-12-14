package event

import (
	"encoding/json"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Prefix identifies structured JSON event lines written to stdout.
const Prefix = "XTRUST_EVENT "

var (
	enabled atomic.Bool
	outMu   sync.Mutex
	outW    io.Writer = os.Stdout
)

// SetEnabled controls whether structured JSON events are emitted.
func SetEnabled(v bool) {
	enabled.Store(v)
}

// Enabled reports whether structured JSON event emission is active.
func Enabled() bool {
	return enabled.Load()
}

// SetWriter overrides the output writer used for emitted events (primarily for tests).
func SetWriter(w io.Writer) {
	outMu.Lock()
	defer outMu.Unlock()
	if w == nil {
		outW = os.Stdout
		return
	}
	outW = w
}

type readyEvent struct {
	Type     string `json:"type"`
	TS       string `json:"ts"`
	Protocol string `json:"protocol"`
	IP       string `json:"ip,omitempty"`
	Version  string `json:"version,omitempty"`
}

type nodeSelectedEvent struct {
	Type      string `json:"type"`
	TS        string `json:"ts"`
	Group     string `json:"group"`
	Node      string `json:"node"`
	ScoreMS   int64  `json:"score_ms"`
	Preserved bool   `json:"preserved"`
}

type healthChangedEvent struct {
	Type                string `json:"type"`
	TS                  string `json:"ts"`
	Healthy             bool   `json:"healthy"`
	State               string `json:"state"`
	Reason              string `json:"reason,omitempty"`
	Detail              string `json:"detail,omitempty"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
}

type keepAliveEvent struct {
	Type       string `json:"type"`
	TS         string `json:"ts"`
	OK         bool   `json:"ok"`
	StatusCode int    `json:"status_code,omitempty"`
	LatencyMS  int64  `json:"latency_ms"`
	Error      string `json:"error,omitempty"`
}

type authExpiredEvent struct {
	Type   string `json:"type"`
	TS     string `json:"ts"`
	Detail string `json:"detail,omitempty"`
}

func emit(v any) {
	if !enabled.Load() {
		return
	}
	data, err := json.Marshal(v)
	if err != nil {
		return
	}
	line := make([]byte, 0, len(Prefix)+len(data)+1)
	line = append(line, Prefix...)
	line = append(line, data...)
	line = append(line, '\n')

	outMu.Lock()
	w := outW
	if w == nil {
		w = os.Stdout
	}
	_, _ = w.Write(line)
	outMu.Unlock()
}

func nowTS() string {
	return time.Now().UTC().Format(time.RFC3339)
}

// EmitReady emits a ready event after VPN setup completes.
func EmitReady(protocol, ip, version string) {
	emit(readyEvent{
		Type:     "ready",
		TS:       nowTS(),
		Protocol: protocol,
		IP:       ip,
		Version:  version,
	})
}

// EmitNodeSelected emits a node_selected event after an aTrust node group choice.
func EmitNodeSelected(group, node string, scoreMS int64, preserved bool) {
	emit(nodeSelectedEvent{
		Type:      "node_selected",
		TS:        nowTS(),
		Group:     group,
		Node:      node,
		ScoreMS:   scoreMS,
		Preserved: preserved,
	})
}

// EmitHealthChanged emits a health_changed event on tunnel health transitions.
func EmitHealthChanged(healthy bool, state, reason, detail string, consecutiveFailures int) {
	emit(healthChangedEvent{
		Type:                "health_changed",
		TS:                  nowTS(),
		Healthy:             healthy,
		State:               state,
		Reason:              reason,
		Detail:              detail,
		ConsecutiveFailures: consecutiveFailures,
	})
}

// EmitKeepAlive emits a keepalive event for each keepalive probe result.
func EmitKeepAlive(ok bool, statusCode int, latencyMS int64, errMsg string) {
	emit(keepAliveEvent{
		Type:       "keepalive",
		TS:         nowTS(),
		OK:         ok,
		StatusCode: statusCode,
		LatencyMS:  latencyMS,
		Error:      errMsg,
	})
}

// EmitAuthExpired emits an auth_expired event before terminating on invalid session.
func EmitAuthExpired(detail string) {
	emit(authExpiredEvent{
		Type:   "auth_expired",
		TS:     nowTS(),
		Detail: detail,
	})
}
