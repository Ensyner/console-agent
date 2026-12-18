package docker

import (
	"regexp"
	"sort"
	"strings"
)

// ServiceDetail é o que o painel do service mostra. Nunca leva valor de
// variável de ambiente nem de segredo: só nomes.
type ServiceDetail struct {
	ID              string        `json:"id"`
	Name            string        `json:"name"`
	Image           string        `json:"image"`
	PreviousImage   string        `json:"previousImage,omitempty"`
	CanRollback     bool          `json:"canRollback"`
	Mode            string        `json:"mode"`
	DesiredReplicas *int          `json:"desiredReplicas"`
	RunningReplicas int           `json:"runningReplicas"`
	CreatedAt       string        `json:"createdAt,omitempty"`
	UpdatedAt       string        `json:"updatedAt,omitempty"`
	UpdateState     string        `json:"updateState,omitempty"`
	UpdateMessage   string        `json:"updateMessage,omitempty"`
	Ports           []Port        `json:"ports"`
	Networks        []string      `json:"networks"`
	Mounts          []Mount       `json:"mounts"`
	Labels          []Label       `json:"labels"`
	EnvKeys         []string      `json:"envKeys"`
	Secrets         []string      `json:"secrets"`
	Configs         []string      `json:"configs"`
	Constraints     []string      `json:"constraints"`
	Resources       Resources     `json:"resources"`
	RestartPolicy   string        `json:"restartPolicy,omitempty"`
	Tasks           []TaskSummary `json:"tasks"`
	Stats           []Stats       `json:"stats"`
}

type Port struct {
	Published int    `json:"published"`
	Target    int    `json:"target"`
	Protocol  string `json:"protocol"`
	Mode      string `json:"mode"`
}

type Mount struct {
	Type     string `json:"type"`
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"readOnly"`
}

type Label struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Masked bool   `json:"masked,omitempty"`
}

type Resources struct {
	CPULimit          float64 `json:"cpuLimit,omitempty"`
	MemoryLimit       int64   `json:"memoryLimit,omitempty"`
	CPUReservation    float64 `json:"cpuReservation,omitempty"`
	MemoryReservation int64   `json:"memoryReservation,omitempty"`
}

// TaskSummary é uma tarefa do service: onde roda, estado e o erro, se caiu.
type TaskSummary struct {
	ID           string `json:"id"`
	Slot         int    `json:"slot,omitempty"`
	Node         string `json:"node,omitempty"`
	State        string `json:"state"`
	DesiredState string `json:"desiredState"`
	Message      string `json:"message,omitempty"`
	Error        string `json:"error,omitempty"`
	ExitCode     *int   `json:"exitCode,omitempty"`
	ContainerID  string `json:"containerId,omitempty"`
	Image        string `json:"image,omitempty"`
	At           string `json:"at,omitempty"`
}

// Stats é o uso de um container do service neste nó, numa leitura só.
type Stats struct {
	ContainerID string  `json:"containerId"`
	CPUPercent  float64 `json:"cpuPercent"`
	MemoryUsage int64   `json:"memoryUsage"`
	MemoryLimit int64   `json:"memoryLimit"`
	NetRx       int64   `json:"netRx"`
	NetTx       int64   `json:"netTx"`
}

// maxTasks limita o histórico de tarefas devolvido.
const maxTasks = 20

// sensitiveLabel marca rótulo cujo valor pode ser credencial (basic auth do
// Traefik, token). O nome aparece; o valor não.
var sensitiveLabel = regexp.MustCompile(`(?i)(pass|secret|token|auth|users|key|credential)`)

func summarizeDetail(raw map[string]any, tasks []any, nodes map[string]string, networks map[string]string) ServiceDetail {
	spec, _ := raw["Spec"].(map[string]any)
	task, _ := spec["TaskTemplate"].(map[string]any)
	container, _ := task["ContainerSpec"].(map[string]any)
	detail := ServiceDetail{
		Ports:       []Port{},
		Networks:    []string{},
		Mounts:      []Mount{},
		Labels:      []Label{},
		EnvKeys:     envKeys(container["Env"]),
		Secrets:     names(container["Secrets"], "SecretName"),
		Configs:     names(container["Configs"], "ConfigName"),
		Constraints: []string{},
		Tasks:       []TaskSummary{},
		Stats:       []Stats{},
		Mode:        "replicated",
	}
	detail.ID, _ = raw["ID"].(string)
	detail.Name, _ = spec["Name"].(string)
	image, _ := container["Image"].(string)
	detail.Image = stripDigest(image)
	if previous, ok := raw["PreviousSpec"].(map[string]any); ok {
		prevTask, _ := previous["TaskTemplate"].(map[string]any)
		prevContainer, _ := prevTask["ContainerSpec"].(map[string]any)
		prevImage, _ := prevContainer["Image"].(string)
		detail.PreviousImage = stripDigest(prevImage)
		detail.CanRollback = true
	}
	mode, _ := spec["Mode"].(map[string]any)
	if replicated, ok := mode["Replicated"].(map[string]any); ok {
		if replicas, ok := replicated["Replicas"].(float64); ok {
			desired := int(replicas)
			detail.DesiredReplicas = &desired
		}
	} else if _, ok := mode["Global"]; ok {
		detail.Mode = "global"
	}
	detail.CreatedAt = isoTime(raw["CreatedAt"])
	detail.UpdatedAt = isoTime(raw["UpdatedAt"])
	if update, ok := raw["UpdateStatus"].(map[string]any); ok {
		detail.UpdateState, _ = update["State"].(string)
		message, _ := update["Message"].(string)
		detail.UpdateMessage = clip(message, 300)
	}
	if endpoint, ok := raw["Endpoint"].(map[string]any); ok {
		for _, item := range asList(endpoint["Ports"]) {
			detail.Ports = append(detail.Ports, Port{
				Published: asInt(item["PublishedPort"]),
				Target:    asInt(item["TargetPort"]),
				Protocol:  asString(item["Protocol"]),
				Mode:      asString(item["PublishMode"]),
			})
		}
	}
	for _, item := range asList(task["Networks"]) {
		target := asString(item["Target"])
		if name := networks[target]; name != "" {
			target = name
		}
		if target != "" {
			detail.Networks = append(detail.Networks, target)
		}
	}
	for _, item := range asList(container["Mounts"]) {
		readOnly, _ := item["ReadOnly"].(bool)
		detail.Mounts = append(detail.Mounts, Mount{
			Type:     asString(item["Type"]),
			Source:   asString(item["Source"]),
			Target:   asString(item["Target"]),
			ReadOnly: readOnly,
		})
	}
	detail.Labels = labels(spec["Labels"])
	if placement, ok := task["Placement"].(map[string]any); ok {
		for _, constraint := range asStrings(placement["Constraints"]) {
			detail.Constraints = append(detail.Constraints, constraint)
		}
	}
	if resources, ok := task["Resources"].(map[string]any); ok {
		limits, _ := resources["Limits"].(map[string]any)
		reservations, _ := resources["Reservations"].(map[string]any)
		detail.Resources = Resources{
			CPULimit:          float64(asInt64(limits["NanoCPUs"])) / 1e9,
			MemoryLimit:       asInt64(limits["MemoryBytes"]),
			CPUReservation:    float64(asInt64(reservations["NanoCPUs"])) / 1e9,
			MemoryReservation: asInt64(reservations["MemoryBytes"]),
		}
	}
	if restart, ok := task["RestartPolicy"].(map[string]any); ok {
		detail.RestartPolicy = asString(restart["Condition"])
	}
	detail.Tasks = summarizeTasks(tasks, nodes)
	for _, item := range detail.Tasks {
		if item.State == "running" {
			detail.RunningReplicas++
		}
	}
	return detail
}

func summarizeTasks(raw []any, nodes map[string]string) []TaskSummary {
	out := make([]TaskSummary, 0, len(raw))
	for _, entry := range raw {
		task, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		status, _ := task["Status"].(map[string]any)
		summary := TaskSummary{
			ID:           short(asString(task["ID"])),
			Slot:         asInt(task["Slot"]),
			Node:         nodes[asString(task["NodeID"])],
			State:        asString(status["State"]),
			DesiredState: asString(task["DesiredState"]),
			Message:      clip(asString(status["Message"]), 200),
			Error:        clip(asString(status["Err"]), 300),
			At:           isoTime(status["Timestamp"]),
		}
		if summary.Node == "" {
			summary.Node = short(asString(task["NodeID"]))
		}
		if containerStatus, ok := status["ContainerStatus"].(map[string]any); ok {
			summary.ContainerID = short(asString(containerStatus["ContainerID"]))
			if code, ok := containerStatus["ExitCode"].(float64); ok && summary.State != "running" {
				value := int(code)
				summary.ExitCode = &value
			}
		}
		if spec, ok := task["Spec"].(map[string]any); ok {
			container, _ := spec["ContainerSpec"].(map[string]any)
			summary.Image = stripDigest(asString(container["Image"]))
		}
		out = append(out, summary)
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].At > out[b].At })
	if len(out) > maxTasks {
		out = out[:maxTasks]
	}
	return out
}

func labels(raw any) []Label {
	values, _ := raw.(map[string]any)
	out := make([]Label, 0, len(values))
	for key, value := range values {
		text, _ := value.(string)
		label := Label{Key: clip(key, 200), Value: clip(text, 300)}
		if sensitiveLabel.MatchString(key) && !strings.HasPrefix(key, "com.docker.stack") {
			label.Value = ""
			label.Masked = true
		}
		out = append(out, label)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Key < out[b].Key })
	if len(out) > 200 {
		out = out[:200]
	}
	return out
}

func names(raw any, field string) []string {
	out := []string{}
	for _, item := range asList(raw) {
		if name := asString(item[field]); name != "" {
			out = append(out, name)
		}
	}
	return out
}
