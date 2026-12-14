package configs

import "testing"

func TestDefault(t *testing.T) {
	cfg := Default()
	if cfg.Protocol != "easyconnect" {
		t.Fatalf("Protocol = %q, want easyconnect", cfg.Protocol)
	}
	if cfg.ServerAddress != "" {
		t.Fatalf("ServerAddress = %q, want derived default", cfg.ServerAddress)
	}
	if cfg.ServerPort != 443 {
		t.Fatalf("ServerPort = %d, want 443", cfg.ServerPort)
	}
	if cfg.SocksBind != ":1080" || cfg.HTTPBind != ":1081" {
		t.Fatalf("proxy defaults = %q, %q", cfg.SocksBind, cfg.HTTPBind)
	}
	if cfg.HealthCheckDomain != "xtrust.health.invalid" {
		t.Fatalf("HealthCheckDomain = %q, want xtrust.health.invalid", cfg.HealthCheckDomain)
	}
	if cfg.NodeProbeTimeoutMS != 2500 {
		t.Fatalf("NodeProbeTimeoutMS = %d, want 2500", cfg.NodeProbeTimeoutMS)
	}
}
