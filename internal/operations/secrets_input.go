package operations

import (
	"fmt"
	"regexp"

	"console/agent/internal/swarm"
)

var (
	serviceNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$`)
	fileTargetPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
	envNamePattern     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
)

func parseService(input map[string]any) (string, error) {
	name, _ := input["service"].(string)
	if !serviceNamePattern.MatchString(name) {
		return "", fmt.Errorf("service inválido")
	}
	return name, nil
}

func checkTarget(mode, target, fileEnv string) error {
	switch mode {
	case swarm.ModeFile:
		if !fileTargetPattern.MatchString(target) {
			return fmt.Errorf("nome de arquivo inválido")
		}
		if fileEnv != "" && !envNamePattern.MatchString(fileEnv) {
			return fmt.Errorf("variável _FILE inválida")
		}
	case swarm.ModeEnv:
		if !envNamePattern.MatchString(target) {
			return fmt.Errorf("nome de variável inválido")
		}
	default:
		return fmt.Errorf("modo de entrega inválido")
	}
	return nil
}

// parseBindings junta cada vínculo ao valor que a API pôs só na entrega.
func parseBindings(input map[string]any) ([]swarm.Binding, error) {
	raw, _ := input["bindings"].([]any)
	values, _ := input["values"].(map[string]any)
	if len(raw) == 0 {
		return nil, fmt.Errorf("nenhum vínculo para entregar")
	}
	out := make([]swarm.Binding, 0, len(raw))
	for _, item := range raw {
		entry, _ := item.(map[string]any)
		binding := swarm.Binding{
			BindingID:   text(entry, "bindingId"),
			SecretID:    text(entry, "secretId"),
			Mode:        text(entry, "mode"),
			Target:      text(entry, "target"),
			Fingerprint: text(entry, "fingerprint"),
			FileEnv:     text(entry, "fileEnv"),
			UID:         text(entry, "uid"),
			GID:         text(entry, "gid"),
		}
		if mode, ok := entry["fileMode"].(float64); ok && mode > 0 && mode <= 0o777 {
			binding.FileMode = uint32(mode)
		}
		if err := checkTarget(binding.Mode, binding.Target, binding.FileEnv); err != nil {
			return nil, err
		}
		if binding.BindingID == "" || binding.SecretID == "" || binding.Fingerprint == "" {
			return nil, fmt.Errorf("vínculo incompleto")
		}
		value, ok := values[binding.BindingID].(string)
		if !ok || value == "" {
			return nil, fmt.Errorf("valor do segredo não chegou na entrega")
		}
		binding.Value = value
		out = append(out, binding)
	}
	return out, nil
}

// Removal é um vínculo a tirar do service.
type Removal struct {
	Mode    string
	Target  string
	FileEnv string
}

func parseRemovals(input map[string]any) ([]Removal, error) {
	raw, _ := input["remove"].([]any)
	if len(raw) == 0 {
		return nil, fmt.Errorf("nenhum vínculo para tirar")
	}
	out := make([]Removal, 0, len(raw))
	for _, item := range raw {
		entry, _ := item.(map[string]any)
		removal := Removal{Mode: text(entry, "mode"), Target: text(entry, "target"), FileEnv: text(entry, "fileEnv")}
		if err := checkTarget(removal.Mode, removal.Target, removal.FileEnv); err != nil {
			return nil, err
		}
		out = append(out, removal)
	}
	return out, nil
}

// Check é um vínculo a conferir nas réplicas.
type Check struct {
	BindingID string
	Mode      string
	Target    string
}

func parseChecks(input map[string]any) ([]Check, string, error) {
	challenge, _ := input["challenge"].(string)
	if len(challenge) < 32 {
		return nil, "", fmt.Errorf("desafio ausente")
	}
	raw, _ := input["checks"].([]any)
	if len(raw) == 0 {
		return nil, "", fmt.Errorf("nada para conferir")
	}
	out := make([]Check, 0, len(raw))
	for _, item := range raw {
		entry, _ := item.(map[string]any)
		check := Check{BindingID: text(entry, "bindingId"), Mode: text(entry, "mode"), Target: text(entry, "target")}
		if err := checkTarget(check.Mode, check.Target, ""); err != nil {
			return nil, "", err
		}
		out = append(out, check)
	}
	return out, challenge, nil
}

func text(entry map[string]any, key string) string {
	value, _ := entry[key].(string)
	return value
}
