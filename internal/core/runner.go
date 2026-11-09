package core

import (
	"context"
	"fmt"
	"log"
	"time"

	"control/agent/internal/config"
	"control/agent/internal/enrollment"
	"control/agent/internal/host"
)

type Runner struct {
	config  config.Config
	logger  *log.Logger
	collect func(path string) host.Snapshot
}

func New(cfg config.Config, logger *log.Logger) Runner {
	return Runner{config: cfg, logger: logger, collect: host.Read}
}

func (r Runner) Run(ctx context.Context) error {
	if err := r.beat(); err != nil {
		return err
	}
	ticker := time.NewTicker(r.config.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.beat(); err != nil {
				return err
			}
		}
	}
}

func (r Runner) beat() error {
	snapshot := r.collect(r.config.DataDir)
	identity := "ausente"
	if enrollment.HasIdentity(r.config.DataDir) {
		identity = "presente"
	}
	r.logger.Printf(
		"heartbeat identidade=%s cpu=%d memoria=%.2f disco=%.2f",
		identity,
		snapshot.CPUCount,
		snapshot.MemoryUsedRatio,
		snapshot.DiskUsedRatio,
	)
	if r.config.ControlPlaneURL == "" {
		return fmt.Errorf("control plane ausente")
	}
	return nil
}
