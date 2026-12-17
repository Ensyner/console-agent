package docker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"console/agent/internal/swarm"
)

// Métodos de segredos de aplicação (plano 17). Só a API do Docker pelo
// socket; nenhum corpo de erro do Docker sai daqui, porque pode ecoar o spec.

var _ swarm.Engine = (*Engine)(nil)

func (e *Engine) InspectService(ctx context.Context, name string) (swarm.Service, error) {
	status, raw, err := e.call(ctx, http.MethodGet, "/v1.41/services/"+url.PathEscape(name), nil)
	if err != nil {
		return swarm.Service{}, err
	}
	if status == http.StatusNotFound {
		return swarm.Service{}, ErrNotFound
	}
	if status >= 300 {
		return swarm.Service{}, swarmError(status, raw)
	}
	var payload struct {
		ID           string
		Version      struct{ Index int }
		Spec         map[string]any
		UpdateStatus *struct {
			State     string
			StartedAt time.Time
			Message   string
		}
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return swarm.Service{}, err
	}
	service := swarm.Service{ID: payload.ID, Version: payload.Version.Index, Spec: payload.Spec}
	if service.Spec == nil {
		service.Spec = map[string]any{}
	}
	service.Name, _ = service.Spec["Name"].(string)
	if payload.UpdateStatus != nil {
		service.UpdateState = payload.UpdateStatus.State
		service.UpdateStartedAt = payload.UpdateStatus.StartedAt
		service.UpdateMessage = payload.UpdateStatus.Message
	}
	return service, nil
}

func (e *Engine) UpdateService(ctx context.Context, service swarm.Service, rollback bool) error {
	body, err := json.Marshal(service.Spec)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/v1.41/services/%s/update?version=%d", url.PathEscape(service.ID), service.Version)
	if rollback {
		path += "&rollback=previous"
	}
	status, raw, err := e.call(ctx, http.MethodPost, path, body)
	if err != nil {
		return err
	}
	if status >= 300 {
		return swarmError(status, raw)
	}
	return nil
}

func (e *Engine) CreateSecret(ctx context.Context, name string, data []byte, labels map[string]string) (string, error) {
	body, err := json.Marshal(map[string]any{
		"Name":   name,
		"Data":   base64.StdEncoding.EncodeToString(data),
		"Labels": labels,
	})
	if err != nil {
		return "", err
	}
	status, raw, err := e.call(ctx, http.MethodPost, "/v1.41/secrets/create", body)
	if err != nil {
		return "", err
	}
	if status == http.StatusConflict {
		// Mesmo nome = mesmo segredo e mesma impressão: reaproveita.
		existing, err := e.InspectSecret(ctx, name)
		return existing.ID, err
	}
	if status >= 300 {
		return "", swarmError(status, raw)
	}
	var created struct{ ID string }
	if err := json.Unmarshal(raw, &created); err != nil {
		return "", err
	}
	return created.ID, nil
}

func (e *Engine) InspectSecret(ctx context.Context, id string) (swarm.SecretRef, error) {
	status, raw, err := e.call(ctx, http.MethodGet, "/v1.41/secrets/"+url.PathEscape(id), nil)
	if err != nil {
		return swarm.SecretRef{}, err
	}
	if status == http.StatusNotFound {
		return swarm.SecretRef{}, ErrNotFound
	}
	if status >= 300 {
		return swarm.SecretRef{}, swarmError(status, raw)
	}
	var payload secretPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return swarm.SecretRef{}, err
	}
	return payload.ref(), nil
}

func (e *Engine) ListManagedSecrets(ctx context.Context) ([]swarm.SecretRef, error) {
	filter := url.QueryEscape(`{"label":["` + swarm.LabelManaged + `=true"]}`)
	status, raw, err := e.call(ctx, http.MethodGet, "/v1.41/secrets?filters="+filter, nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, swarmError(status, raw)
	}
	var payload []secretPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	out := make([]swarm.SecretRef, 0, len(payload))
	for _, item := range payload {
		out = append(out, item.ref())
	}
	return out, nil
}

func (e *Engine) RemoveSecret(ctx context.Context, id string) error {
	status, raw, err := e.call(ctx, http.MethodDelete, "/v1.41/secrets/"+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	if status >= 300 && status != http.StatusNotFound {
		return swarmError(status, raw)
	}
	return nil
}

func (e *Engine) ReferencedSecretIDs(ctx context.Context) (map[string]bool, error) {
	status, raw, err := e.call(ctx, http.MethodGet, "/v1.41/services", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, swarmError(status, raw)
	}
	var services []struct{ Spec map[string]any }
	if err := json.Unmarshal(raw, &services); err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, service := range services {
		if service.Spec == nil {
			continue
		}
		for _, id := range swarm.FileSecrets(service.Spec) {
			out[id] = true
		}
	}
	return out, nil
}

func (e *Engine) RunningTasks(ctx context.Context, service string) ([]swarm.Task, error) {
	filter := url.QueryEscape(`{"service":["` + service + `"],"desired-state":["running"]}`)
	status, raw, err := e.call(ctx, http.MethodGet, "/v1.41/tasks?filters="+filter, nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, swarmError(status, raw)
	}
	var payload []struct {
		ID     string
		Slot   int
		NodeID string
		Status struct{ State string }
		Spec   struct {
			ContainerSpec struct {
				Env     []string
				Secrets []struct {
					SecretID string
					File     struct{ Name string }
				}
			}
		}
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	out := make([]swarm.Task, 0, len(payload))
	for _, item := range payload {
		task := swarm.Task{ID: item.ID, Slot: item.Slot, NodeID: item.NodeID, State: item.Status.State, Env: item.Spec.ContainerSpec.Env}
		for _, secret := range item.Spec.ContainerSpec.Secrets {
			task.Secrets = append(task.Secrets, swarm.TaskSecret{SecretID: secret.SecretID, Target: secret.File.Name})
		}
		out = append(out, task)
	}
	return out, nil
}

func (e *Engine) NodeName(ctx context.Context, id string) (string, error) {
	status, raw, err := e.call(ctx, http.MethodGet, "/v1.41/nodes/"+url.PathEscape(id), nil)
	if err != nil {
		return "", err
	}
	if status >= 300 {
		return "", swarmError(status, raw)
	}
	var payload struct {
		Description struct{ Hostname string }
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", err
	}
	return payload.Description.Hostname, nil
}

// WatchServiceUpdates chama onChange com o nome do service a cada evento de
// criação ou atualização, até o contexto acabar ou o stream cair.
func (e *Engine) WatchServiceUpdates(ctx context.Context, onChange func(name string)) error {
	if _, err := os.Stat(e.socket); err != nil {
		return fmt.Errorf("socket do Docker não encontrado")
	}
	filter := url.QueryEscape(`{"type":["service"],"event":["create","update"]}`)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/v1.41/events?filters="+filter, nil)
	if err != nil {
		return err
	}
	stream := &http.Client{Transport: e.http.Transport}
	response, err := stream.Do(request)
	if err != nil {
		return fmt.Errorf("docker indisponível")
	}
	defer response.Body.Close()
	if response.StatusCode >= 300 {
		return fmt.Errorf("docker respondeu %d", response.StatusCode)
	}
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	for scanner.Scan() {
		var event struct {
			Actor struct{ Attributes map[string]string }
		}
		if json.Unmarshal(scanner.Bytes(), &event) == nil {
			if name := event.Actor.Attributes["name"]; name != "" {
				onChange(name)
			}
		}
	}
	return scanner.Err()
}

// ErrNotFound é o 404 do Docker.
var ErrNotFound = swarm.ErrNotFound

func (e *Engine) call(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	if _, err := os.Stat(e.socket); err != nil {
		return 0, nil, fmt.Errorf("socket do Docker não encontrado")
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, "http://docker"+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := e.http.Do(request)
	if err != nil {
		return 0, nil, fmt.Errorf("docker indisponível")
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	return response.StatusCode, payload, err
}

// swarmError traduz a resposta do Docker sem repassar o corpo inteiro: a
// mensagem do Docker é curta e não ecoa valores, mas é cortada por garantia.
func swarmError(status int, raw []byte) error {
	var payload struct{ Message string }
	_ = json.Unmarshal(raw, &payload)
	message := strings.TrimSpace(payload.Message)
	if strings.Contains(message, "not a swarm manager") || strings.Contains(message, "This node is not") {
		return fmt.Errorf("este servidor não é manager do Swarm")
	}
	if len(message) > 160 {
		message = message[:160]
	}
	if message == "" {
		return fmt.Errorf("docker respondeu %d", status)
	}
	return fmt.Errorf("docker respondeu %d: %s", status, message)
}

type secretPayload struct {
	ID   string
	Spec struct {
		Name   string
		Labels map[string]string
	}
}

func (p secretPayload) ref() swarm.SecretRef {
	return swarm.SecretRef{ID: p.ID, Name: p.Spec.Name, Labels: p.Spec.Labels}
}
