package operations

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"console/agent/internal/docker"
	"console/agent/internal/swarm"
)

// DockerActions é o que o painel do service e dos containers pede ao Docker.
// Fica fora de Docker para que os testes antigos não precisem implementar.
type DockerActions interface {
	ServiceDetail(ctx context.Context, name string) (any, error)
	ServiceLogs(ctx context.Context, name string, options docker.LogOptions) (any, error)
	ContainerLogs(ctx context.Context, id string, options docker.LogOptions) (any, error)
	ScaleService(ctx context.Context, name string, replicas int) (any, error)
	UpdateServiceImage(ctx context.Context, name, image string) (any, error)
	RollbackService(ctx context.Context, name string) (any, error)
	ContainerAction(ctx context.Context, id, action string) (any, error)
}

// MaxReplicas é o teto aceito na escala.
const MaxReplicas = 50

var (
	containerPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)
	// imagePattern aceita registro, caminho, tag e digest; sem espaço nem aspas.
	imagePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9._/:-]{0,250}[a-zA-Z0-9_.-])?(@sha256:[a-f0-9]{64})?$`)
)

func dockerAction(ctx context.Context, name string, input map[string]any, engine Docker) Outcome {
	actions, ok := engine.(DockerActions)
	if !ok || engine == nil {
		return failed("socket do Docker não encontrado")
	}
	result, err := runDockerAction(ctx, name, input, actions)
	if errors.Is(err, swarm.ErrNotFound) {
		return failed("não encontrado no Docker deste servidor")
	}
	if err != nil {
		return failed(err.Error())
	}
	return Outcome{Status: "completed", Result: result}
}

func runDockerAction(ctx context.Context, name string, input map[string]any, actions DockerActions) (any, error) {
	switch name {
	case DockerContainerLogs, DockerContainerStart, DockerContainerStop, DockerContainerRestart:
		id, _ := input["container"].(string)
		if !containerPattern.MatchString(id) {
			return nil, fmt.Errorf("container inválido")
		}
		switch name {
		case DockerContainerLogs:
			return actions.ContainerLogs(ctx, id, logOptions(input))
		case DockerContainerStart:
			return actions.ContainerAction(ctx, id, "start")
		case DockerContainerStop:
			return actions.ContainerAction(ctx, id, "stop")
		default:
			return actions.ContainerAction(ctx, id, "restart")
		}
	}
	service, err := parseService(input)
	if err != nil {
		return nil, err
	}
	switch name {
	case DockerServiceInspect:
		return actions.ServiceDetail(ctx, service)
	case DockerServiceLogs:
		return actions.ServiceLogs(ctx, service, logOptions(input))
	case DockerServiceScale:
		replicas, ok := input["replicas"].(float64)
		if !ok || replicas < 0 || replicas > MaxReplicas || replicas != float64(int(replicas)) {
			return nil, fmt.Errorf("réplicas devem ser um inteiro de 0 a %d", MaxReplicas)
		}
		return actions.ScaleService(ctx, service, int(replicas))
	case DockerServiceImage:
		image, _ := input["image"].(string)
		if !imagePattern.MatchString(image) {
			return nil, fmt.Errorf("imagem inválida")
		}
		return actions.UpdateServiceImage(ctx, service, image)
	default:
		return actions.RollbackService(ctx, service)
	}
}

// logOptions lê tail e since (segundos desde a época) da entrada.
func logOptions(input map[string]any) docker.LogOptions {
	options := docker.LogOptions{}
	if tail, ok := input["tail"].(float64); ok {
		options.Tail = int(tail)
	}
	if since, ok := input["since"].(float64); ok && since > 0 {
		options.Since = time.Unix(int64(since), 0)
	}
	return docker.NormalizeLogOptions(options)
}
