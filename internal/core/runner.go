package core

import (
	"context"
	"errors"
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
	now     func() time.Time
}

func New(cfg config.Config, logger *log.Logger) Runner {
	return Runner{
		config:  cfg,
		logger:  logger,
		collect: host.Read,
		plane:   plane.New(cfg.ControlPlaneURL),
		engine:  docker.NewSocket(""),
		started: time.Now(),
		now:     time.Now,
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
	return r.runOperations(loaded.Credential, pending, snapshot)
}

// runOperations executa cada pedido uma única vez. O desfecho é gravado no
// ledger antes do envio, para que um resultado que não chegou à API seja
// reenviado no próximo heartbeat sem executar de novo.
func (r Runner) runOperations(credential string, pending []plane.PendingOperation, snapshot host.Snapshot) error {
	ledger, err := operations.LoadLedger(r.config.DataDir)
	if err != nil {
		return err
	}
	for _, operation := range pending {
		if _, done := ledger.Get(operation.ID); done {
			r.logger.Printf("operação %s já executada; não repete", operation.ID)
			continue
		}
		var outcome operations.Outcome
		if operations.Overdue(operation.DeadlineAt, r.clock()) {
			r.logger.Printf("operação %s chegou vencida; não executa", operation.ID)
			outcome = operations.Expired()
		} else {
			outcome = operations.Execute(context.Background(), operation.Name, operation.Input, snapshot, r.engine)
		}
		ledger.Record(operation.ID, outcome, r.clock())
		if err := ledger.Save(r.clock()); err != nil {
			return err
		}
	}
	for _, id := range ledger.Unreported() {
		entry, _ := ledger.Get(id)
		reportErr := r.plane.Report(context.Background(), credential, id, plane.Report{
			Status: entry.Outcome.Status,
			Result: entry.Outcome.Result,
			Error:  entry.Outcome.Error,
		})
		var status *plane.StatusError
		if errors.As(reportErr, &status) && status.Permanent() {
			r.logger.Printf("resultado da operação %s recusado (%d); descartado", id, status.Code)
			ledger.MarkReported(id)
			continue
		}
		if reportErr != nil {
			r.logger.Printf("resultado da operação %s não entregue; tenta no próximo heartbeat", id)
			continue
		}
		ledger.MarkReported(id)
	}
	return ledger.Save(r.clock())
}

func (r Runner) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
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
