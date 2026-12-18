package swarm

import (
	"encoding/json"
	"strings"
)

// Managed é o que o Console entregou ao service, lido do label: chave → impressão.
func Managed(spec map[string]any) map[string]string {
	out := map[string]string{}
	labels, _ := spec["Labels"].(map[string]any)
	raw, _ := labels[LabelBindings].(string)
	if raw == "" {
		return out
	}
	_ = json.Unmarshal([]byte(raw), &out)
	return out
}

// SetManaged grava o label; mapa vazio tira o label.
func SetManaged(spec map[string]any, managed map[string]string) {
	labels, _ := spec["Labels"].(map[string]any)
	if labels == nil {
		labels = map[string]any{}
	}
	if len(managed) == 0 {
		delete(labels, LabelBindings)
	} else {
		raw, _ := json.Marshal(managed)
		labels[LabelBindings] = string(raw)
	}
	spec["Labels"] = labels
}

func containerSpec(spec map[string]any) map[string]any {
	task, _ := spec["TaskTemplate"].(map[string]any)
	if task == nil {
		task = map[string]any{}
		spec["TaskTemplate"] = task
	}
	container, _ := task["ContainerSpec"].(map[string]any)
	if container == nil {
		container = map[string]any{}
		task["ContainerSpec"] = container
	}
	return container
}

// FileSecrets devolve alvo → SecretID dos secrets montados pelo spec.
func FileSecrets(spec map[string]any) map[string]string {
	out := map[string]string{}
	list, _ := containerSpec(spec)["Secrets"].([]any)
	for _, item := range list {
		entry, _ := item.(map[string]any)
		file, _ := entry["File"].(map[string]any)
		name, _ := file["Name"].(string)
		id, _ := entry["SecretID"].(string)
		if name != "" {
			out[name] = id
		}
	}
	return out
}

// PutFile monta o secret no alvo, trocando o que já estiver no mesmo alvo.
func PutFile(spec map[string]any, target, secretID, secretName, uid, gid string, mode uint32) {
	container := containerSpec(spec)
	list, _ := container["Secrets"].([]any)
	kept := make([]any, 0, len(list)+1)
	for _, item := range list {
		if fileTarget(item) != target {
			kept = append(kept, item)
		}
	}
	if uid == "" {
		uid = "0"
	}
	if gid == "" {
		gid = "0"
	}
	if mode == 0 {
		// Leitura para todos, como o padrão do próprio Docker: a app costuma rodar
		// com usuário sem root (USER node) e o arquivo fica num tmpfs só do container.
		mode = 0o444
	}
	kept = append(kept, map[string]any{
		"SecretID":   secretID,
		"SecretName": secretName,
		"File":       map[string]any{"Name": target, "UID": uid, "GID": gid, "Mode": mode},
	})
	container["Secrets"] = kept
}

// DropFile tira o secret montado no alvo.
func DropFile(spec map[string]any, target string) {
	container := containerSpec(spec)
	list, _ := container["Secrets"].([]any)
	kept := make([]any, 0, len(list))
	for _, item := range list {
		if fileTarget(item) != target {
			kept = append(kept, item)
		}
	}
	container["Secrets"] = kept
}

func fileTarget(item any) string {
	entry, _ := item.(map[string]any)
	file, _ := entry["File"].(map[string]any)
	name, _ := file["Name"].(string)
	return name
}

// EnvNames devolve os nomes de variável do spec.
func EnvNames(spec map[string]any) map[string]bool {
	out := map[string]bool{}
	for _, item := range envList(spec) {
		name, _, _ := strings.Cut(item, "=")
		out[name] = true
	}
	return out
}

// PutEnv define a variável, trocando a que já existir.
func PutEnv(spec map[string]any, name, value string) {
	kept := dropEnv(envList(spec), name)
	kept = append(kept, name+"="+value)
	setEnv(spec, kept)
}

// DropEnv tira a variável.
func DropEnv(spec map[string]any, name string) {
	setEnv(spec, dropEnv(envList(spec), name))
}

func envList(spec map[string]any) []string {
	raw, _ := containerSpec(spec)["Env"].([]any)
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if text, ok := item.(string); ok {
			out = append(out, text)
		}
	}
	return out
}

func dropEnv(list []string, name string) []string {
	out := make([]string, 0, len(list))
	for _, item := range list {
		if key, _, _ := strings.Cut(item, "="); key != name {
			out = append(out, item)
		}
	}
	return out
}

func setEnv(spec map[string]any, list []string) {
	values := make([]any, len(list))
	for index, item := range list {
		values[index] = item
	}
	containerSpec(spec)["Env"] = values
}

// EnvValue lê o valor de uma variável numa lista KEY=valor.
func EnvValue(env []string, name string) (string, bool) {
	for _, item := range env {
		if key, value, ok := strings.Cut(item, "="); ok && key == name {
			return value, true
		}
	}
	return "", false
}

// BaseEnv é o nome da variável que um X_FILE substitui ("" se não for _FILE).
func BaseEnv(fileEnv string) string {
	if base, ok := strings.CutSuffix(fileEnv, "_FILE"); ok && base != "" {
		return base
	}
	return ""
}

// SpecEnv devolve as variáveis do spec do service (KEY=valor), na ordem.
func SpecEnv(spec map[string]any) []string { return envList(spec) }
