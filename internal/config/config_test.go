package config

import (
	"testing"
	"time"
)

func TestLoadRequiresControlPlaneURL(t *testing.T) {
	t.Setenv("CONTROL_PLANE_URL", "")
	t.Setenv("HEARTBEAT_INTERVAL", "")
	t.Setenv("AGENT_DATA_DIR", "")
	t.Setenv("ENROLLMENT_TOKEN", "")

	_, err := Load()
	if err == nil {
		t.Fatal("esperava erro sem CONTROL_PLANE_URL")
	}
}

func TestLoadAppliesDefaults(t *testing.T) {
	t.Setenv("CONTROL_PLANE_URL", "http://localhost:3001")
	t.Setenv("HEARTBEAT_INTERVAL", "")
	t.Setenv("AGENT_DATA_DIR", "")
	t.Setenv("ENROLLMENT_TOKEN", "once")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ControlPlaneURL != "http://localhost:3001" {
		t.Fatalf("url: %s", cfg.ControlPlaneURL)
	}
	if cfg.DataDir != defaultDataDir {
		t.Fatalf("data dir: %s", cfg.DataDir)
	}
	if cfg.HeartbeatInterval != defaultHeartbeat {
		t.Fatalf("intervalo: %s", cfg.HeartbeatInterval)
	}
	if cfg.EnrollmentToken != "once" {
		t.Fatal("token não foi lido")
	}
}

func TestLoadRejectsNonPositiveInterval(t *testing.T) {
	t.Setenv("CONTROL_PLANE_URL", "http://localhost:3001")
	t.Setenv("HEARTBEAT_INTERVAL", "0s")

	_, err := Load()
	if err == nil {
		t.Fatal("esperava erro para intervalo não positivo")
	}

	t.Setenv("HEARTBEAT_INTERVAL", "nope")
	_, err = Load()
	if err == nil {
		t.Fatal("esperava erro para duração inválida")
	}

	t.Setenv("HEARTBEAT_INTERVAL", "15s")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HeartbeatInterval != 15*time.Second {
		t.Fatalf("intervalo: %s", cfg.HeartbeatInterval)
	}
}

func TestLoadOTLPIngestURL(t *testing.T) {
	t.Setenv("CONTROL_PLANE_URL", "http://localhost:3001")
	t.Setenv("HEARTBEAT_INTERVAL", "")
	cases := map[string]bool{
		"":                                   true,
		"https://ingest-console.ensyner.com": true,
		"http://localhost:4320":              true,
		"http://ingest.exemplo.com":          false,
		"ingest.exemplo.com":                 false,
	}
	for raw, ok := range cases {
		t.Setenv("OTLP_INGEST_URL", raw)
		cfg, err := Load()
		if ok && (err != nil || cfg.OTLPIngestURL != raw) {
			t.Errorf("%q: esperava aceitar, veio %v", raw, err)
		}
		if !ok && err == nil {
			t.Errorf("%q: esperava recusar", raw)
		}
	}
}
