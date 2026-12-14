package event

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func TestEmitDisabledNoOp(t *testing.T) {
	var buf bytes.Buffer
	SetWriter(&buf)
	defer SetWriter(nil)
	SetEnabled(false)

	EmitReady("atrust", "10.0.0.1", "v1.0.0")
	EmitHealthChanged(false, "degraded", "keepalive_failed", "timeout", 2)
	if buf.Len() != 0 {
		t.Fatalf("expected no output when disabled, got %q", buf.String())
	}
}

func TestEmitSchemasAndConcurrentWrites(t *testing.T) {
	var buf safeBuffer
	SetWriter(&buf)
	defer func() {
		SetEnabled(false)
		SetWriter(nil)
	}()
	SetEnabled(true)

	EmitReady("atrust", "10.100.12.11", "v1.0.0")
	EmitNodeSelected("group-1", "117.144.94.228:441", 120, false)
	EmitHealthChanged(false, "degraded", "keepalive_failed", "eof", 2)
	EmitKeepAlive(true, 200, 45, "")
	EmitAuthExpired("invalid SID")

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			EmitKeepAlive(false, 0, 1000, "timeout")
		}()
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 21 {
		t.Fatalf("line count = %d, want 21", len(lines))
	}

	wantTypes := []string{"ready", "node_selected", "health_changed", "keepalive", "auth_expired"}
	for i, wantType := range wantTypes {
		line := lines[i]
		if !strings.HasPrefix(line, Prefix) {
			t.Fatalf("line %d missing prefix: %q", i, line)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, Prefix)), &payload); err != nil {
			t.Fatalf("line %d invalid json: %v", i, err)
		}
		if payload["type"] != wantType {
			t.Fatalf("line %d type = %v, want %s", i, payload["type"], wantType)
		}
		if _, ok := payload["ts"].(string); !ok {
			t.Fatalf("line %d missing ts: %v", i, payload)
		}
	}
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}
