package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"
)

// Ações do painel do service e dos containers (logs, detalhe, escala,
// imagem, rollback). Tudo pela API do Docker no socket local.

// ServiceDetail devolve spec resumido, tarefas e uso dos containers locais.
func (e *Engine) ServiceDetail(ctx context.Context, name string) (any, error) {
	raw, err := e.object(ctx, "/v1.41/services/"+url.PathEscape(name))
	if err != nil {
		return nil, err
	}
	filter := url.QueryEscape(`{"service":["` + name + `"]}`)
	tasks, _ := e.get(ctx, "/v1.41/tasks?filters="+filter)
	taskList, _ := tasks.([]any)
	detail := summarizeDetail(raw, taskList, e.nodeNames(ctx), e.networkNames(ctx))
	detail.Stats = e.statsOf(ctx, detail.Tasks)
	return detail, nil
}

// ServiceLogs lê as últimas linhas do service (todas as réplicas).
func (e *Engine) ServiceLogs(ctx context.Context, name string, options LogOptions) (any, error) {
	return e.logs(ctx, "/v1.41/services/"+url.PathEscape(name)+"/logs", options)
}

// ContainerLogs lê as últimas linhas de um container local.
func (e *Engine) ContainerLogs(ctx context.Context, id string, options LogOptions) (any, error) {
	return e.logs(ctx, "/v1.41/containers/"+url.PathEscape(id)+"/logs", options)
}

// ScaleService muda o número de réplicas. Service global não escala.
func (e *Engine) ScaleService(ctx context.Context, name string, replicas int) (any, error) {
	service, err := e.InspectService(ctx, name)
	if err != nil {
		return nil, err
	}
	mode, _ := service.Spec["Mode"].(map[string]any)
	replicated, ok := mode["Replicated"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("service global não tem número de réplicas")
	}
	previous := asInt(replicated["Replicas"])
	replicated["Replicas"] = replicas
	if err := e.UpdateService(ctx, service, false); err != nil {
		return nil, err
	}
	return map[string]any{"service": name, "replicas": replicas, "previousReplicas": previous}, nil
}

// UpdateServiceImage troca a imagem (ou a mesma tag, para baixar a versão
// nova). A credencial do registro é a que já está no service.
func (e *Engine) UpdateServiceImage(ctx context.Context, name, image string) (any, error) {
	service, err := e.InspectService(ctx, name)
	if err != nil {
		return nil, err
	}
	task, _ := service.Spec["TaskTemplate"].(map[string]any)
	container, _ := task["ContainerSpec"].(map[string]any)
	if container == nil {
		return nil, fmt.Errorf("service sem container")
	}
	previous := stripDigest(asString(container["Image"]))
	container["Image"] = image
	force, _ := task["ForceUpdate"].(float64)
	task["ForceUpdate"] = force + 1
	if err := e.UpdateService(ctx, service, false); err != nil {
		return nil, err
	}
	return map[string]any{"service": name, "image": image, "previousImage": previous}, nil
}

// RollbackService volta o service ao spec anterior que o Swarm guardou.
func (e *Engine) RollbackService(ctx context.Context, name string) (any, error) {
	service, err := e.InspectService(ctx, name)
	if err != nil {
		return nil, err
	}
	if err := e.UpdateService(ctx, service, true); err != nil {
		return nil, err
	}
	return map[string]any{"service": name}, nil
}

// ContainerAction inicia, para ou reinicia um container local.
func (e *Engine) ContainerAction(ctx context.Context, id, action string) (any, error) {
	switch action {
	case "start", "stop", "restart":
	default:
		return nil, fmt.Errorf("ação de container desconhecida")
	}
	path := "/v1.41/containers/" + url.PathEscape(id) + "/" + action
	if action != "start" {
		path += "?t=10"
	}
	status, raw, err := e.call(ctx, http.MethodPost, path, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, fmt.Errorf("container não encontrado")
	}
	if status >= 300 && status != http.StatusNotModified {
		return nil, swarmError(status, raw)
	}
	return map[string]any{"container": id, "action": action}, nil
}

func (e *Engine) object(ctx context.Context, path string) (map[string]any, error) {
	status, raw, err := e.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if status >= 300 {
		return nil, swarmError(status, raw)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func (e *Engine) logs(ctx context.Context, path string, options LogOptions) (any, error) {
	options = NormalizeLogOptions(options)
	query := url.Values{}
	query.Set("stdout", "1")
	query.Set("stderr", "1")
	query.Set("timestamps", "1")
	query.Set("tail", strconv.Itoa(options.Tail))
	if !options.Since.IsZero() {
		query.Set("since", strconv.FormatInt(options.Since.Unix(), 10))
	}
	if _, err := os.Stat(e.socket); err != nil {
		return nil, fmt.Errorf("socket do Docker não encontrado")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+path+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	client := *e.http
	client.Timeout = 0
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("docker indisponível")
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxLogRead))
	if err != nil && len(raw) == 0 {
		return nil, err
	}
	if response.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if response.StatusCode >= 300 {
		return nil, swarmError(response.StatusCode, raw)
	}
	return parseLogs(raw), nil
}

func (e *Engine) nodeNames(ctx context.Context) map[string]string {
	out := map[string]string{}
	nodes, err := e.get(ctx, "/v1.41/nodes")
	if err != nil {
		return out
	}
	for _, node := range asList(nodes) {
		description, _ := node["Description"].(map[string]any)
		out[asString(node["ID"])] = asString(description["Hostname"])
	}
	return out
}

func (e *Engine) networkNames(ctx context.Context) map[string]string {
	out := map[string]string{}
	networks, err := e.get(ctx, "/v1.41/networks")
	if err != nil {
		return out
	}
	for _, network := range asList(networks) {
		out[asString(network["Id"])] = asString(network["Name"])
	}
	return out
}

// statsOf lê, em paralelo, o uso dos containers em execução neste nó.
// Container de outro nó não existe aqui e fica de fora.
func (e *Engine) statsOf(ctx context.Context, tasks []TaskSummary) []Stats {
	var (
		mu  sync.Mutex
		out = []Stats{}
		wg  sync.WaitGroup
	)
	for _, task := range tasks {
		if task.State != "running" || task.ContainerID == "" {
			continue
		}
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			raw, err := e.object(ctx, "/v1.41/containers/"+url.PathEscape(id)+"/stats?stream=false")
			if err != nil {
				return
			}
			stats := summarizeStats(id, raw)
			mu.Lock()
			out = append(out, stats)
			mu.Unlock()
		}(task.ContainerID)
	}
	wg.Wait()
	return out
}

func summarizeStats(id string, raw map[string]any) Stats {
	cpu, _ := raw["cpu_stats"].(map[string]any)
	precpu, _ := raw["precpu_stats"].(map[string]any)
	usage, _ := cpu["cpu_usage"].(map[string]any)
	preUsage, _ := precpu["cpu_usage"].(map[string]any)
	cpuDelta := asFloat(usage["total_usage"]) - asFloat(preUsage["total_usage"])
	systemDelta := asFloat(cpu["system_cpu_usage"]) - asFloat(precpu["system_cpu_usage"])
	online := asFloat(cpu["online_cpus"])
	if online == 0 {
		online = 1
	}
	stats := Stats{ContainerID: id}
	if cpuDelta > 0 && systemDelta > 0 {
		stats.CPUPercent = cpuDelta / systemDelta * online * 100
	}
	memory, _ := raw["memory_stats"].(map[string]any)
	detail, _ := memory["stats"].(map[string]any)
	stats.MemoryUsage = asInt64(memory["usage"])
	if inactive := asInt64(detail["inactive_file"]); inactive > 0 && inactive < stats.MemoryUsage {
		stats.MemoryUsage -= inactive
	} else if cache := asInt64(detail["cache"]); cache > 0 && cache < stats.MemoryUsage {
		stats.MemoryUsage -= cache
	}
	stats.MemoryLimit = asInt64(memory["limit"])
	networks, _ := raw["networks"].(map[string]any)
	for _, value := range networks {
		network, _ := value.(map[string]any)
		stats.NetRx += asInt64(network["rx_bytes"])
		stats.NetTx += asInt64(network["tx_bytes"])
	}
	return stats
}

func asFloat(raw any) float64 {
	number, _ := raw.(float64)
	return number
}
