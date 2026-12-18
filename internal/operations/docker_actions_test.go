package operations

import (
	"context"
	"testing"

	"console/agent/internal/docker"
	"console/agent/internal/host"
)

type fakeActions struct {
	fakeDocker
	calls   []string
	options docker.LogOptions
}

func (f *fakeActions) ServiceDetail(_ context.Context, name string) (any, error) {
	f.calls = append(f.calls, "detail:"+name)
	return map[string]any{"name": name}, nil
}

func (f *fakeActions) ServiceLogs(_ context.Context, name string, options docker.LogOptions) (any, error) {
	f.calls = append(f.calls, "logs:"+name)
	f.options = options
	return docker.LogResult{}, nil
}

func (f *fakeActions) ContainerLogs(_ context.Context, id string, options docker.LogOptions) (any, error) {
	f.calls = append(f.calls, "clogs:"+id)
	f.options = options
	return docker.LogResult{}, nil
}

func (f *fakeActions) ScaleService(_ context.Context, name string, replicas int) (any, error) {
	f.calls = append(f.calls, "scale:"+name)
	return replicas, nil
}

func (f *fakeActions) UpdateServiceImage(_ context.Context, name, image string) (any, error) {
	f.calls = append(f.calls, "image:"+name+"="+image)
	return nil, nil
}

func (f *fakeActions) RollbackService(_ context.Context, name string) (any, error) {
	f.calls = append(f.calls, "rollback:"+name)
	return nil, nil
}

func (f *fakeActions) ContainerAction(_ context.Context, id, action string) (any, error) {
	f.calls = append(f.calls, action+":"+id)
	return nil, nil
}

func run(engine Docker, name string, input map[string]any) Outcome {
	return Execute(context.Background(), name, input, host.Snapshot{}, engine)
}

func TestDockerActionsReachTheEngine(t *testing.T) {
	engine := &fakeActions{}
	cases := []struct {
		name  string
		input map[string]any
	}{
		{DockerServiceInspect, map[string]any{"service": "api"}},
		{DockerServiceLogs, map[string]any{"service": "api", "tail": float64(99999)}},
		{DockerServiceScale, map[string]any{"service": "api", "replicas": float64(3)}},
		{DockerServiceImage, map[string]any{"service": "api", "image": "ghcr.io/ensyner/api:1.2"}},
		{DockerServiceRollback, map[string]any{"service": "api"}},
		{DockerContainerLogs, map[string]any{"container": "abc123"}},
		{DockerContainerStart, map[string]any{"container": "abc123"}},
		{DockerContainerStop, map[string]any{"container": "abc123"}},
		{DockerContainerRestart, map[string]any{"container": "abc123"}},
	}
	for _, item := range cases {
		if outcome := run(engine, item.name, item.input); outcome.Status != "completed" {
			t.Fatalf("%s: %+v", item.name, outcome)
		}
	}
	if len(engine.calls) != len(cases) {
		t.Fatalf("%v", engine.calls)
	}
	if engine.options.Tail != docker.DefaultLogTail {
		t.Fatalf("tail sem padrão: %d", engine.options.Tail)
	}
}

func TestDockerActionsRefuseBadInput(t *testing.T) {
	engine := &fakeActions{}
	for _, item := range []struct {
		name  string
		input map[string]any
	}{
		{DockerServiceInspect, map[string]any{"service": "../x"}},
		{DockerServiceScale, map[string]any{"service": "api", "replicas": float64(-1)}},
		{DockerServiceScale, map[string]any{"service": "api", "replicas": float64(51)}},
		{DockerServiceScale, map[string]any{"service": "api", "replicas": 1.5}},
		{DockerServiceImage, map[string]any{"service": "api", "image": "api; rm -rf /"}},
		{DockerServiceImage, map[string]any{"service": "api", "image": ""}},
		{DockerContainerStop, map[string]any{"container": "../../x"}},
	} {
		if outcome := run(engine, item.name, item.input); outcome.Status != "failed" {
			t.Fatalf("%s %v passou", item.name, item.input)
		}
	}
	if len(engine.calls) != 0 {
		t.Fatalf("chamou o Docker: %v", engine.calls)
	}
}

func TestLogsStayOffDisk(t *testing.T) {
	if !IsConnector(DockerServiceLogs) || !IsConnector(DockerContainerLogs) || IsConnector(DockerServiceInspect) {
		t.Fatal("log de service precisa ser volátil")
	}
}
