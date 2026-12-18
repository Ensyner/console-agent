package docker

import (
	"strings"
	"time"
)

// Service é o recorte de um service do Swarm que sai da VPS.
// Nunca leva env, secrets, configs, mounts nem labels (fora o console.vault).
type Service struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	Image           string `json:"image"`
	Mode            string `json:"mode"`
	DesiredReplicas *int   `json:"desiredReplicas"`
	RunningReplicas int    `json:"runningReplicas"`
	UpdatedAt       string `json:"updatedAt,omitempty"`
	// EnvKeys são só os nomes das variáveis do service, nunca os valores:
	// o Console cruza com os segredos do cofre para achar quem usa cada um.
	EnvKeys []string `json:"envKeys,omitempty"`
	// VaultApp é o label console.vault do service: a app declara que recebe
	// do cofre e com qual nome. O Console liga sozinho o que ela pedir.
	VaultApp string `json:"vaultApp,omitempty"`
}

// VaultLabel é o label que a app põe no stack para receber do cofre.
const VaultLabel = "console.vault"

// vaultApp devolve o valor do label console.vault, se for um nome curto e simples.
func vaultApp(labels any) string {
	items, _ := labels.(map[string]any)
	value, _ := items[VaultLabel].(string)
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 63 {
		return ""
	}
	for _, r := range value {
		ok := r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.'
		if !ok {
			return ""
		}
	}
	return value
}

// Container é o recorte de um container local.
type Container struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Image   string `json:"image"`
	State   string `json:"state"`
	Status  string `json:"status"`
	Service string `json:"service,omitempty"`
}

// maxItems limita o tamanho do resultado enviado à API.
const maxItems = 500

func summarizeServices(raw any, tasks any) []Service {
	running := runningByService(tasks)
	items, _ := raw.([]any)
	out := make([]Service, 0, len(items))
	for _, item := range items {
		if len(out) == maxItems {
			break
		}
		service, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id, _ := service["ID"].(string)
		spec, _ := service["Spec"].(map[string]any)
		name, _ := spec["Name"].(string)
		task, _ := spec["TaskTemplate"].(map[string]any)
		container, _ := task["ContainerSpec"].(map[string]any)
		image, _ := container["Image"].(string)
		summary := Service{
			EnvKeys:         envKeys(container["Env"]),
			VaultApp:        vaultApp(spec["Labels"]),
			ID:              id,
			Name:            name,
			Image:           stripDigest(image),
			Mode:            "replicated",
			RunningReplicas: running[id],
		}
		mode, _ := spec["Mode"].(map[string]any)
		if replicated, ok := mode["Replicated"].(map[string]any); ok {
			if replicas, ok := replicated["Replicas"].(float64); ok {
				desired := int(replicas)
				summary.DesiredReplicas = &desired
			}
		} else if _, ok := mode["Global"]; ok {
			summary.Mode = "global"
		}
		if updated, ok := service["UpdatedAt"].(string); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, updated); err == nil {
				summary.UpdatedAt = parsed.UTC().Format(time.RFC3339)
			}
		}
		out = append(out, summary)
	}
	return out
}

// maxEnvKeys limita os nomes de variáveis enviados por service.
const maxEnvKeys = 200

// envKeys tira de "NOME=valor" só o NOME. O valor nunca sai do agente.
func envKeys(raw any) []string {
	items, _ := raw.([]any)
	keys := make([]string, 0, len(items))
	seen := map[string]bool{}
	for _, item := range items {
		entry, _ := item.(string)
		name, _, _ := strings.Cut(entry, "=")
		if name == "" || seen[name] || len(keys) == maxEnvKeys {
			continue
		}
		seen[name] = true
		keys = append(keys, name)
	}
	return keys
}

func runningByService(tasks any) map[string]int {
	counts := map[string]int{}
	items, _ := tasks.([]any)
	for _, item := range items {
		task, ok := item.(map[string]any)
		if !ok {
			continue
		}
		status, _ := task["Status"].(map[string]any)
		if state, _ := status["State"].(string); state != "running" {
			continue
		}
		if id, _ := task["ServiceID"].(string); id != "" {
			counts[id]++
		}
	}
	return counts
}

func summarizeContainers(raw any) []Container {
	items, _ := raw.([]any)
	out := make([]Container, 0, len(items))
	for _, item := range items {
		if len(out) == maxItems {
			break
		}
		container, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id, _ := container["Id"].(string)
		if len(id) > 12 {
			id = id[:12]
		}
		name := ""
		if names, ok := container["Names"].([]any); ok && len(names) > 0 {
			first, _ := names[0].(string)
			name = strings.TrimPrefix(first, "/")
		}
		image, _ := container["Image"].(string)
		state, _ := container["State"].(string)
		status, _ := container["Status"].(string)
		labels, _ := container["Labels"].(map[string]any)
		service, _ := labels["com.docker.swarm.service.name"].(string)
		out = append(out, Container{
			ID:      id,
			Name:    name,
			Image:   stripDigest(image),
			State:   state,
			Status:  status,
			Service: service,
		})
	}
	return out
}

// stripDigest tira o "@sha256:..." que o Swarm acrescenta à imagem.
func stripDigest(image string) string {
	if at := strings.Index(image, "@"); at >= 0 {
		return image[:at]
	}
	return image
}
