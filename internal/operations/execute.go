package operations

import (
	"context"

	"console/agent/internal/host"
)

type Docker interface {
	ListServices(ctx context.Context) (any, error)
	ListContainers(ctx context.Context) (any, error)
	RestartService(ctx context.Context, name string) error
}

type Outcome struct {
	Status string
	Result any
	Error  string
}

func Execute(ctx context.Context, name string, input map[string]any, snapshot host.Snapshot, engine Docker) Outcome {
	if !Known(name) {
		return failed("operação fora do catálogo")
	}
	switch name {
	case HostMetricsRead:
		return Outcome{Status: "completed", Result: metrics(snapshot)}
	case DockerServiceList:
		return fromDocker(engine, func() (any, error) { return engine.ListServices(ctx) })
	case DockerContainerList:
		return fromDocker(engine, func() (any, error) { return engine.ListContainers(ctx) })
	case DockerServiceRestart:
		serviceName, _ := input["service"].(string)
		if engine == nil {
			return failed("socket do Docker não encontrado")
		}
		if err := engine.RestartService(ctx, serviceName); err != nil {
			return failed(err.Error())
		}
		return Outcome{Status: "completed", Result: map[string]string{"service": serviceName}}
	default:
		return failed("operação fora do catálogo")
	}
}

func metrics(snapshot host.Snapshot) map[string]any {
	body := map[string]any{
		"cpuCount":        snapshot.CPUCount,
		"collectedAt":     snapshot.CollectedAt,
		"memoryUsedRatio": nil,
		"diskUsedRatio":   nil,
	}
	if snapshot.MemoryKnown {
		body["memoryUsedRatio"] = snapshot.MemoryUsedRatio
	}
	if snapshot.DiskKnown {
		body["diskUsedRatio"] = snapshot.DiskUsedRatio
	}
	return body
}

func fromDocker(engine Docker, read func() (any, error)) Outcome {
	if engine == nil {
		return failed("socket do Docker não encontrado")
	}
	value, err := read()
	if err != nil {
		return failed(err.Error())
	}
	return Outcome{Status: "completed", Result: value}
}

func failed(message string) Outcome {
	return Outcome{Status: "failed", Error: message}
}
