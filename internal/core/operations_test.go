package core

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"console/agent/internal/config"
	"console/agent/internal/host"
	"console/agent/internal/operations"
	"console/agent/internal/plane"
)

type countingDocker struct{ lists int }

func (d *countingDocker) ListServices(context.Context) (any, error) {
	d.lists++
	return []string{"web"}, nil
}
func (d *countingDocker) ListContainers(context.Context) (any, error)  { return nil, nil }
func (d *countingDocker) RestartService(context.Context, string) error { return nil }

type fakePlane struct {
	mu       sync.Mutex
	reports  map[string][]plane.Report
	statuses []int
}

func (f *fakePlane) server(t *testing.T) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/agent-operations/"), "/result")
		var report plane.Report
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Errorf("corpo: %v", err)
		}
		f.reports[id] = append(f.reports[id], report)
		status := http.StatusNoContent
		if len(f.statuses) > 0 {
			status, f.statuses = f.statuses[0], f.statuses[1:]
		}
		w.WriteHeader(status)
	}))
}

func newTestRunner(t *testing.T, url string, engine *countingDocker, now time.Time) (Runner, *bytes.Buffer) {
	var output bytes.Buffer
	return Runner{
		config: config.Config{
			ControlPlaneURL:   url,
			DataDir:           t.TempDir(),
			HeartbeatInterval: time.Hour,
		},
		logger: log.New(&output, "", 0),
		plane:  plane.New(url),
		engine: engine,
		now:    func() time.Time { return now },
		state:  newSharedState(),
	}, &output
}

func TestOverdueOperationIsNotExecuted(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}}
	server := fake.server(t)
	defer server.Close()
	engine := &countingDocker{}
	runner, _ := newTestRunner(t, server.URL, engine, now)

	err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{
		{ID: "op-1", Name: "docker.service.list", DeadlineAt: now.Add(-time.Second)},
	}, host.Snapshot{})
	if err != nil {
		t.Fatal(err)
	}
	if engine.lists != 0 {
		t.Fatal("operação vencida não pode tocar no Docker")
	}
	got := fake.reports["op-1"]
	if len(got) != 1 || got[0].Status != "failed" || !strings.Contains(got[0].Error, "prazo vencido") {
		t.Fatalf("resultado: %+v", got)
	}
}

func TestSameOperationRunsOnce(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}}
	server := fake.server(t)
	defer server.Close()
	engine := &countingDocker{}
	runner, _ := newTestRunner(t, server.URL, engine, now)
	op := plane.PendingOperation{ID: "op-1", Name: "docker.service.list", DeadlineAt: now.Add(time.Minute)}

	for range 2 {
		if err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{}); err != nil {
			t.Fatal(err)
		}
	}
	if engine.lists != 1 {
		t.Fatalf("executou %d vezes", engine.lists)
	}
	if len(fake.reports["op-1"]) != 1 {
		t.Fatalf("resultado enviado %d vezes", len(fake.reports["op-1"]))
	}
}

func TestUndeliveredResultIsResentWithoutRunningAgain(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}, statuses: []int{http.StatusBadGateway}}
	server := fake.server(t)
	defer server.Close()
	engine := &countingDocker{}
	runner, output := newTestRunner(t, server.URL, engine, now)

	op := plane.PendingOperation{ID: "op-1", Name: "docker.service.list", DeadlineAt: now.Add(time.Minute)}
	if err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "tenta no próximo heartbeat") {
		t.Fatalf("log: %s", output.String())
	}
	if err := runner.runOperations(context.Background(), "cred", nil, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if engine.lists != 1 {
		t.Fatalf("executou %d vezes", engine.lists)
	}
	got := fake.reports["op-1"]
	if len(got) != 2 || got[1].Status != "completed" {
		t.Fatalf("reenvios: %+v", got)
	}
	if err := runner.runOperations(context.Background(), "cred", nil, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if len(fake.reports["op-1"]) != 2 {
		t.Fatal("resultado entregue não deveria ser reenviado")
	}
}

func TestRejectedResultIsDropped(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}, statuses: []int{http.StatusNotFound}}
	server := fake.server(t)
	defer server.Close()
	runner, output := newTestRunner(t, server.URL, &countingDocker{}, now)

	op := plane.PendingOperation{ID: "op-1", Name: "host.metrics.read", DeadlineAt: now.Add(time.Minute)}
	if err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if err := runner.runOperations(context.Background(), "cred", nil, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if len(fake.reports["op-1"]) != 1 {
		t.Fatalf("404 não deveria ser repetido: %d envios", len(fake.reports["op-1"]))
	}
	if !strings.Contains(output.String(), "descartado") {
		t.Fatalf("log: %s", output.String())
	}
}

func TestConnectorSecretNeverReachesDiskOrReport(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}}
	server := fake.server(t)
	defer server.Close()
	runner, output := newTestRunner(t, server.URL, &countingDocker{}, now)
	op := plane.PendingOperation{
		ID:         "op-redis",
		Name:       "connector.redis.ping",
		DeadlineAt: now.Add(time.Minute),
		Input: map[string]any{
			"connectionId": "c-1",
			"connection":   map[string]any{"kind": "redis", "host": "127.0.0.1", "port": float64(1)},
			"secret":       "S3nh4-do-redis",
		},
	}

	if err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	got := fake.reports["op-redis"]
	if len(got) != 1 || got[0].Status != "failed" {
		t.Fatalf("porta fechada deveria falhar: %+v", got)
	}
	ledger, err := os.ReadFile(operations.LedgerPath(runner.config.DataDir))
	if err != nil {
		t.Fatal(err)
	}
	for _, place := range []string{string(ledger), got[0].Error, output.String()} {
		if strings.Contains(place, "S3nh4-do-redis") || strings.Contains(place, "127.0.0.1:1") {
			t.Fatalf("segredo ou alvo vazou: %q", place)
		}
	}
}

// blockingDocker segura a listagem até o contexto ser cancelado.
type blockingDocker struct{ started chan struct{} }

func (d *blockingDocker) ListServices(ctx context.Context) (any, error) {
	close(d.started)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (d *blockingDocker) ListContainers(context.Context) (any, error)  { return nil, nil }
func (d *blockingDocker) RestartService(context.Context, string) error { return nil }

func TestCancelCutsRunningOperation(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}}
	server := fake.server(t)
	defer server.Close()
	runner, _ := newTestRunner(t, server.URL, &countingDocker{}, now)
	engine := &blockingDocker{started: make(chan struct{})}
	runner.engine = engine
	op := plane.PendingOperation{ID: "op-1", Name: "docker.service.list", DeadlineAt: now.Add(time.Minute)}

	done := make(chan error, 1)
	go func() {
		done <- runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{})
	}()
	<-engine.started
	// A mesma operação entregue de novo enquanto roda não executa duas vezes.
	if err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	runner.state.cancels.cancel([]string{"op-1"})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("operação não foi cortada")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	reports := fake.reports["op-1"]
	if len(reports) != 1 || reports[0].Status != "failed" || reports[0].Error != CancelledMessage {
		t.Fatalf("relatório: %+v", reports)
	}
}

func TestCancelBeforeStartSkipsWork(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakePlane{reports: map[string][]plane.Report{}}
	server := fake.server(t)
	defer server.Close()
	engine := &blockingDocker{started: make(chan struct{})}
	runner, _ := newTestRunner(t, server.URL, &countingDocker{}, now)
	runner.engine = engine
	runner.state.cancels.cancel([]string{"op-2"})
	op := plane.PendingOperation{ID: "op-2", Name: "docker.service.list", DeadlineAt: now.Add(time.Minute)}
	if err := runner.runOperations(context.Background(), "cred", []plane.PendingOperation{op}, host.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if reports := fake.reports["op-2"]; len(reports) != 1 || reports[0].Error != CancelledMessage {
		t.Fatalf("relatório: %+v", reports)
	}
}
