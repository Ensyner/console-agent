package config

import (
	"fmt"
	"net/url"
	"os"
	"time"
)

const (
	defaultHeartbeat = 30 * time.Second
	defaultDataDir   = "data"
)

type Config struct {
	ControlPlaneURL   string
	EnrollmentToken   string
	DataDir           string
	HeartbeatInterval time.Duration
	// OTLPIngestURL liga o receptor de traces (plano 15). Vazio: desligado.
	OTLPIngestURL string
	// OTLPListen: vazio ou "auto" usa o IP privado da VPS na porta 4318.
	OTLPListen string
	// HostShellDisabled recusa o terminal da máquina (HOST_SHELL=off).
	HostShellDisabled bool
}

func Load() (Config, error) {
	controlPlaneURL := os.Getenv("CONTROL_PLANE_URL")
	if controlPlaneURL == "" {
		return Config{}, fmt.Errorf("CONTROL_PLANE_URL é obrigatório")
	}

	interval := defaultHeartbeat
	if raw := os.Getenv("HEARTBEAT_INTERVAL"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("HEARTBEAT_INTERVAL: %w", err)
		}
		if parsed <= 0 {
			return Config{}, fmt.Errorf("HEARTBEAT_INTERVAL deve ser positivo")
		}
		interval = parsed
	}

	dataDir := os.Getenv("AGENT_DATA_DIR")
	if dataDir == "" {
		dataDir = defaultDataDir
	}

	ingestURL := os.Getenv("OTLP_INGEST_URL")
	if ingestURL != "" {
		parsed, err := url.Parse(ingestURL)
		local := parsed != nil && parsed.Scheme == "http" && (parsed.Hostname() == "localhost" || parsed.Hostname() == "127.0.0.1")
		if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && !local) {
			return Config{}, fmt.Errorf("OTLP_INGEST_URL precisa ser https://")
		}
	}

	return Config{
		OTLPIngestURL:     ingestURL,
		OTLPListen:        os.Getenv("OTLP_LISTEN"),
		ControlPlaneURL:   controlPlaneURL,
		EnrollmentToken:   os.Getenv("ENROLLMENT_TOKEN"),
		DataDir:           dataDir,
		HeartbeatInterval: interval,
		HostShellDisabled: os.Getenv("HOST_SHELL") == "off",
	}, nil
}
