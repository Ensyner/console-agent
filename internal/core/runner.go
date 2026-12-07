package core

import (
	"context"
	"fmt"
	"log"
	"time"

	"console/agent/internal/config"
	"console/agent/internal/docker"
	"console/agent/internal/enrollment"
	"console/agent/internal/host"
	"console/agent/internal/operations"
	"console/agent/internal/plane"
)

const version = "0.1.0"

type Runner struct {
	config  config.Config
	logger  *log.Logger
	collect func(path string) host.Snapshot
	plane   *plane.Client
	engine  operations.Docker
	started time.Time
}

func New(cfg config.Config, logger *log.Logger) Runner {
	return Runner{
		config:  cfg,
		logger:  logger,
		collect: host.Read,
		plane:   plane.New(cfg.ControlPlaneURL),
		engine:  docker.NewSocket(""),
		started: time.Now(),
	}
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
	if r.plane == nil {
		return nil
	}
	if err := r.ensureIdentity(); err != nil {
		return err
	}
	if !enrollment.HasIdentity(r.config.DataDir) {
		return nil
	}
	loaded, err := enrollment.Load(r.config.DataDir)
	if err != nil {
		return err
	}
	pending, err := r.plane.Heartbeat(
		context.Background(),
		loaded.Credential,
		version,
		int(time.Since(r.started).Seconds()),
		snapshot,
	)
	if err != nil {
		return err
	}
	for _, operation := range pending {
		outcome := operations.Execute(context.Background(), operation.Name, operation.Input, snapshot, r.engine)
		reportErr := r.plane.Report(context.Background(), loaded.Credential, operation.ID, plane.Report{
			Status: outcome.Status,
			Result: outcome.Result,
			Error:  outcome.Error,
		})
		if reportErr != nil {
			r.logger.Printf("resultado da operação %s não entregue", operation.ID)
		}
	}
	return nil
}

func (r Runner) ensureIdentity() error {
	if enrollment.HasIdentity(r.config.DataDir) || r.config.EnrollmentToken == "" {
		return nil
	}
	enrolled, err := r.plane.Enroll(context.Background(), r.config.EnrollmentToken)
	if err != nil {
		return fmt.Errorf("enrollment recusado")
	}
	if err := enrollment.Save(r.config.DataDir, enrollment.Identity{
		AgentID:    enrolled.AgentID,
		Credential: enrolled.Credential,
	}); err != nil {
		return err
	}
	r.logger.Print("identidade gravada")
	return nil
}
