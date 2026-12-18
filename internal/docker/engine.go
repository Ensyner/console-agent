package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"
)

type Engine struct {
	socket string
	http   *http.Client
}

func NewSocket(path string) *Engine {
	if path == "" {
		path = "/var/run/docker.sock"
	}
	return &Engine{
		socket: path,
		http: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", path)
				},
			},
		},
	}
}

// ListServices devolve o resumo dos services, com réplicas em execução.
func (e *Engine) ListServices(ctx context.Context) (any, error) {
	services, err := e.get(ctx, "/v1.41/services")
	if err != nil {
		return nil, err
	}
	filter := url.QueryEscape(`{"desired-state":["running"]}`)
	tasks, err := e.get(ctx, "/v1.41/tasks?filters="+filter)
	if err != nil {
		return nil, err
	}
	summaries := summarizeServices(services, tasks)
	e.addDeclaredEnv(ctx, summaries)
	return summaries, nil
}

// addDeclaredEnv lê o label console.env da imagem de cada service (uma
// leitura por imagem). Imagem que não está neste nó fica sem a lista.
func (e *Engine) addDeclaredEnv(ctx context.Context, services []Service) {
	cache := map[string][]string{}
	for i := range services {
		ref := services[i].imageRef
		if ref == "" {
			continue
		}
		if _, ok := cache[ref]; !ok {
			cache[ref] = e.imageEnv(ctx, ref)
		}
		services[i].DeclaredEnv = cache[ref]
	}
}

func (e *Engine) imageEnv(ctx context.Context, ref string) []string {
	for _, candidate := range []string{ref, stripDigest(ref)} {
		image, err := e.get(ctx, "/v1.41/images/"+url.PathEscape(candidate)+"/json")
		if err != nil {
			continue
		}
		info, _ := image.(map[string]any)
		config, _ := info["Config"].(map[string]any)
		return declaredEnv(config["Labels"])
	}
	return nil
}

// ListContainers devolve o resumo de todos os containers, parados inclusive.
func (e *Engine) ListContainers(ctx context.Context) (any, error) {
	containers, err := e.get(ctx, "/v1.41/containers/json?all=true")
	if err != nil {
		return nil, err
	}
	return summarizeContainers(containers), nil
}

func (e *Engine) RestartService(ctx context.Context, name string) error {
	if name == "" {
		return fmt.Errorf("service sem nome")
	}
	current, err := e.get(ctx, "/v1.41/services/"+url.PathEscape(name))
	if err != nil {
		return err
	}
	payload, ok := current.(map[string]any)
	if !ok {
		return fmt.Errorf("resposta do Docker sem service")
	}
	version := versionIndex(payload)
	spec, _ := payload["Spec"].(map[string]any)
	task, _ := spec["TaskTemplate"].(map[string]any)
	force, _ := task["ForceUpdate"].(float64)
	task["ForceUpdate"] = force + 1
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	_, err = e.do(ctx, http.MethodPost, fmt.Sprintf("/v1.41/services/%s/update?version=%d", url.PathEscape(name), version), raw)
	return err
}

func (e *Engine) get(ctx context.Context, path string) (any, error) {
	raw, err := e.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

func (e *Engine) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	if _, err := os.Stat(e.socket); err != nil {
		return nil, fmt.Errorf("socket do Docker não encontrado")
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, "http://docker"+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := e.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("docker indisponível")
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("docker respondeu %d", response.StatusCode)
	}
	return payload, nil
}

func versionIndex(service map[string]any) int {
	version, _ := service["Version"].(map[string]any)
	index, _ := version["Index"].(float64)
	return int(index)
}
