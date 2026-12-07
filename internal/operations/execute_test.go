package operations

import (
	"context"
	"errors"
	"testing"
	"time"

	"console/agent/internal/host"
)

type fakeDocker struct {
	services   any
	containers any
	err        error
	restarted  string
}

func (f *fakeDocker) ListServices(context.Context) (any, error) {
	return f.services, f.err
}

func (f *fakeDocker) ListContainers(context.Context) (any, error) {
	return f.containers, f.err
}

func (f *fakeDocker) RestartService(_ context.Context, name string) error {
	f.restarted = name
	return f.err
}

func TestUnknownOperationIsRefused(t *testing.T) {
	outcome := Execute(context.Background(), "shell.exec", nil, host.Snapshot{}, &fakeDocker{})
	if outcome.Status != "failed" || outcome.Error != "operação fora do catálogo" {
		t.Fatalf("%+v", outcome)
	}
}

func TestMetricsKeepsUnknownMemoryNull(t *testing.T) {
	outcome := Execute(context.Background(), HostMetricsRead, nil, host.Snapshot{
		CPUCount:    4,
		DiskKnown:   true,
		CollectedAt: time.Unix(10, 0).UTC(),
	}, nil)
	body := outcome.Result.(map[string]any)
	if body["memoryUsedRatio"] != nil {
		t.Fatalf("memória desconhecida virou %v", body["memoryUsedRatio"])
	}
	if body["diskUsedRatio"] == nil {
		t.Fatal("disco conhecido sumiu")
	}
}

func TestRestartUsesServiceName(t *testing.T) {
	engine := &fakeDocker{}
	outcome := Execute(context.Background(), DockerServiceRestart, map[string]any{"service": "api"}, host.Snapshot{}, engine)
	if outcome.Status != "completed" || engine.restarted != "api" {
		t.Fatalf("%+v %s", outcome, engine.restarted)
	}
}

func TestDockerFailureIsExplained(t *testing.T) {
	engine := &fakeDocker{err: errors.New("socket do Docker não encontrado")}
	outcome := Execute(context.Background(), DockerServiceList, nil, host.Snapshot{}, engine)
	if outcome.Status != "failed" || outcome.Error == "" {
		t.Fatalf("%+v", outcome)
	}
}
