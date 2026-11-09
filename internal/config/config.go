package config

import (
	"fmt"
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

	return Config{
		ControlPlaneURL:   controlPlaneURL,
		EnrollmentToken:   os.Getenv("ENROLLMENT_TOKEN"),
		DataDir:           dataDir,
		HeartbeatInterval: interval,
	}, nil
}
