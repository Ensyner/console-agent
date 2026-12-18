package core

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"console/agent/internal/config"
	"console/agent/internal/docker"
	"console/agent/internal/enrollment"
	"console/agent/internal/host"
	"console/agent/internal/operations"
	"console/agent/internal/otlp"
	"console/agent/internal/plane"
	"console/agent/internal/terminal"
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
	// state é compartilhado entre o heartbeat e o canal rápido.
	state *sharedState
}

// sharedState serializa o uso do ledger e guarda em memória o resultado das
// operações de conector, que não vai para o disco.
type sharedState struct {
	mu         sync.Mutex
	volatile   map[string]any
	cancels    *cancelRegistry
	deliveries *deliveryStore
}

func newSharedState() *sharedState {
	return &sharedState{volatile: map[string]any{}, cancels: newCancelRegistry()}
}

func newSharedStateIn(dataDir string) *sharedState {
	state := newSharedState()
	state.deliveries = newDeliveryStore(dataDir)
	return state
}

// ResultLostMessage é o desfecho de um resultado de conector que se perdeu
// num reinício antes de chegar à API.
const ResultLostMessage = "resultado perdido: o agente reiniciou antes de enviar"

// O motor do Docker atende também o painel do service (logs, escala...).
var _ operations.DockerActions = (*docker.Engine)(nil)

func New(cfg config.Config, logger *log.Logger) Runner {
	return Runner{
		config:  cfg,
		logger:  logger,
		collect: host.Read,
		plane:   plane.New(cfg.ControlPlaneURL),
		engine:  docker.NewSocket(""),
		started: time.Now(),
		now:     time.Now,
		state:   newSharedStateIn(cfg.DataDir),
	}
}

// FatalError é o que não melhora com outra tentativa: token de instalação
// recusado ou credencial revogada. O processo sai para não insistir.
type FatalError struct{ Reason string }

func (e *FatalError) Error() string { return e.Reason }

// Run só devolve erro fatal. Falha de rede ou da API vira log e o ciclo
// tenta de novo no próximo intervalo.
func (r Runner) Run(ctx context.Context) error {
	if r.state == nil {
		r.state = newSharedState()
	}
	if err := r.tick(ctx); err != nil {
		return err
	}
	go r.waitLoop(ctx)
	r.startOTLP(ctx)
	r.watchSecrets(ctx)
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
	delivery, err := r.plane.Heartbeat(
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
	r.state.cancels.cancel(delivery.Cancel)
	return r.runOperations(ctx, loaded.Credential, delivery.Operations, snapshot)
}

// runOperations executa cada pedido uma única vez. O desfecho é gravado no
// ledger antes do envio, para que um resultado que não chegou à API seja
// reenviado no próximo heartbeat sem executar de novo. A execução roda fora
// da trava do ledger: o canal rápido segue recebendo pedidos de cancelamento
// enquanto uma consulta longa roda.
func (r Runner) runOperations(ctx context.Context, credential string, pending []plane.PendingOperation, snapshot host.Snapshot) error {
	if r.state == nil {
		r.state = newSharedState()
	}
	todo, err := r.reserve(pending)
	if err != nil {
		return err
	}
	for index, operation := range todo {
		outcome := r.execute(operation, snapshot)
		if err := r.record(operation, outcome); err != nil {
			for _, rest := range todo[index+1:] {
				r.state.cancels.release(rest.ID)
			}
			return err
		}
	}
	return r.report(ctx, credential)
}

// reserve tira os já executados (ledger) e os que já estão rodando.
func (r Runner) reserve(pending []plane.PendingOperation) ([]plane.PendingOperation, error) {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	ledger, err := operations.LoadLedger(r.config.DataDir)
	if err != nil {
		return nil, err
	}
	todo := make([]plane.PendingOperation, 0, len(pending))
	for _, operation := range pending {
		if _, done := ledger.Get(operation.ID); done || !r.state.cancels.claim(operation.ID) {
			r.logger.Printf("operação %s já executada; não repete", operation.ID)
			continue
		}
		todo = append(todo, operation)
	}
	return todo, nil
}

// execute roda a operação com um contexto que o pedido de cancelamento corta.
func (r Runner) execute(operation plane.PendingOperation, snapshot host.Snapshot) operations.Outcome {
	if operations.Overdue(operation.DeadlineAt, r.clock()) {
		r.logger.Printf("operação %s chegou vencida; não executa", operation.ID)
		r.state.cancels.release(operation.ID)
		return operations.Expired()
	}
	ctx, finish := r.state.cancels.run(operation.ID)
	if service := secretServiceOf(operation.Name, operation.Input); service != "" && r.state.deliveries != nil {
		release := r.state.deliveries.hold(service)
		defer release()
	}
	var outcome operations.Outcome
	if operation.Name == operations.TerminalSessionOpen {
		outcome = r.openTerminal(operation.Input)
	} else {
		outcome = operations.Execute(ctx, operation.Name, operation.Input, snapshot, r.engine)
	}
	r.rememberDeliveries(operation.Name, outcome)
	if finish() && outcome.Status != "completed" {
		r.logger.Printf("operação %s cancelada", operation.ID)
		outcome = operations.Outcome{Status: "failed", Error: CancelledMessage}
	}
	return outcome
}

func (r Runner) record(operation plane.PendingOperation, outcome operations.Outcome) error {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	ledger, err := operations.LoadLedger(r.config.DataDir)
	if err != nil {
		return err
	}
	if operations.IsConnector(operation.Name) {
		r.state.volatile[operation.ID] = outcome.Result
		ledger.RecordVolatile(operation.ID, outcome, r.clock())
	} else {
		ledger.Record(operation.ID, outcome, r.clock())
	}
	return ledger.Save(r.clock())
}

// report envia os desfechos ainda não entregues, do mais antigo ao mais novo.
func (r Runner) report(ctx context.Context, credential string) error {
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	ledger, err := operations.LoadLedger(r.config.DataDir)
	if err != nil {
		return err
	}
	for _, id := range ledger.Unreported() {
		entry, _ := ledger.Get(id)
		report := plane.Report{
			Status: entry.Outcome.Status,
			Result: entry.Outcome.Result,
			Error:  entry.Outcome.Error,
		}
		if entry.Volatile && entry.Outcome.Status == "completed" {
			result, kept := r.state.volatile[id]
			if kept {
				report.Result = result
			} else {
				report = plane.Report{Status: "failed", Error: ResultLostMessage}
			}
		}
		reportErr := r.plane.Report(ctx, credential, id, report)
		var status *plane.StatusError
		if errors.As(reportErr, &status) && status.Permanent() {
			r.logger.Printf("resultado da operação %s recusado (%d); descartado", id, status.Code)
			ledger.MarkReported(id)
			delete(r.state.volatile, id)
			continue
		}
		if reportErr != nil {
			r.logger.Printf("resultado da operação %s não entregue; tenta no próximo heartbeat", id)
			continue
		}
		ledger.MarkReported(id)
		delete(r.state.volatile, id)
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

// Pausas do canal rápido: depois de erro e quando a API ainda não tem a rota.
const (
	waitRetryDelay       = 5 * time.Second
	waitUnsupportedDelay = 5 * time.Minute
)

// waitLoop é o canal rápido (ADR-006): fica em long-poll na API e executa
// assim que chega operação, sem esperar o próximo heartbeat. O heartbeat
// continua sendo quem decide erro fatal (credencial recusada).
func (r Runner) waitLoop(ctx context.Context) {
	for ctx.Err() == nil {
		delay := r.waitOnce(ctx)
		if delay == 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (r Runner) waitOnce(ctx context.Context) time.Duration {
	if r.plane == nil || !enrollment.HasIdentity(r.config.DataDir) {
		return waitRetryDelay
	}
	loaded, err := enrollment.Load(r.config.DataDir)
	if err != nil {
		return waitRetryDelay
	}
	delivery, err := r.plane.Wait(ctx, loaded.Credential)
	var status *plane.StatusError
	if errors.As(err, &status) && (status.Code == 404 || status.Code == 405) {
		return waitUnsupportedDelay
	}
	if err != nil {
		return waitRetryDelay
	}
	r.state.cancels.cancel(delivery.Cancel)
	if len(delivery.Operations) == 0 {
		return 0
	}
	// Roda em paralelo e volta logo para o long-poll: é por ele que chega o
	// pedido de cancelamento de uma consulta longa.
	snapshot := r.collect(r.config.DataDir)
	go func() {
		if err := r.runOperations(ctx, loaded.Credential, delivery.Operations, snapshot); err != nil {
			r.logger.Printf("canal rápido: %v", err)
		}
	}()
	return 0
}

// startOTLP liga o receptor de traces no IP privado da VPS quando
// OTLP_INGEST_URL está definido (plano 15). Sem IP privado ou com a porta
// ocupada, tenta de novo a cada 30 s; nada disso derruba o agente.
func (r Runner) startOTLP(ctx context.Context) {
	if r.config.OTLPIngestURL == "" {
		return
	}
	relay := otlp.NewRelay(r.config.OTLPIngestURL, r.credential, r.logger)
	go func() {
		for {
			if err := r.serveOTLP(ctx, relay); err != nil {
				r.logger.Printf("otlp: receptor parado: %v; tenta de novo em 30s", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
		}
	}()
}

func (r Runner) serveOTLP(ctx context.Context, relay *otlp.Relay) error {
	ifaces, err := otlp.SystemInterfaces()
	if err != nil {
		return err
	}
	addr, err := otlp.ResolveListen(r.config.OTLPListen, ifaces)
	if err != nil {
		return err
	}
	r.logger.Printf("otlp: recebendo traces em http://%s/v1/traces", addr)
	return otlp.Serve(ctx, addr, relay)
}

// credential lê a identidade a cada lote: depois de reinstalar, vale a nova.
func (r Runner) credential() string {
	if !enrollment.HasIdentity(r.config.DataDir) {
		return ""
	}
	loaded, err := enrollment.Load(r.config.DataDir)
	if err != nil {
		return ""
	}
	return loaded.Credential
}

// O motor do Docker também abre o shell do terminal.
var _ terminal.Docker = (*docker.Engine)(nil)
