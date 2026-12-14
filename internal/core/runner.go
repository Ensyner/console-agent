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

// Version vem do build (-ldflags "-X console/agent/internal/core.Version=v0.2.0").
// Sem isso, "dev".
var Version = "dev"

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

// FatalError é o que não melhora com outra tentativa: token de instalação
// recusado ou credencial revogada. O processo sai para não insistir.
type FatalError struct{ Reason string }

func (e *FatalError) Error() string { return e.Reason }

// Run só devolve erro fatal. Falha de rede ou da API vira log e o ciclo
// tenta de novo no próximo intervalo.
func (r Runner) Run(ctx context.Context) error {
	if err := r.tick(ctx); err != nil {
		return err
	}
	ticker := time.NewTicker(r.config.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.tick(ctx); err != nil {
				return err
			}
		}
	}
}

func (r Runner) tick(ctx context.Context) error {
	err := r.beat(ctx)
	if err == nil || ctx.Err() != nil {
		return nil
	}
	var fatal *FatalError
	if errors.As(err, &fatal) {
		return fatal
	}
	r.logger.Printf("ciclo falhou: %v; tenta de novo em %s", err, r.config.HeartbeatInterval)
	return nil
}

func (r Runner) beat(ctx context.Context) error {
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
	if err := r.ensureIdentity(ctx); err != nil {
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
		ctx,
		loaded.Credential,
		Version,
		int(time.Since(r.started).Seconds()),
		snapshot,
	)
	var status *plane.StatusError
	if errors.As(err, &status) && (status.Code == 401 || status.Code == 403) {
		return &FatalError{Reason: "credencial do agente recusada; reinstale pela ficha do servidor"}
	}
	if err != nil {
		return err
	}
	return r.runOperations(ctx, loaded.Credential, pending, snapshot)
}

// runOperations executa cada pedido uma única vez. O desfecho é gravado no
// ledger antes do envio, para que um resultado que não chegou à API seja
// reenviado no próximo heartbeat sem executar de novo.
func (r Runner) runOperations(ctx context.Context, credential string, pending []plane.PendingOperation, snapshot host.Snapshot) error {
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
		reportErr := r.plane.Report(ctx, credential, id, plane.Report{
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

func (r Runner) ensureIdentity(ctx context.Context) error {
	if enrollment.HasIdentity(r.config.DataDir) || r.config.EnrollmentToken == "" {
		return nil
	}
	enrolled, err := r.plane.Enroll(ctx, r.config.EnrollmentToken)
	var status *plane.StatusError
	if errors.As(err, &status) && status.Permanent() {
		return &FatalError{Reason: "token de instalação recusado; gere outro na ficha do servidor"}
	}
	if err != nil {
		return fmt.Errorf("enrollment: %w", err)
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
