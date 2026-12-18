package operations

import (
	"context"
	"strings"

	"console/agent/internal/swarm"
)

// CapturedEnv é uma variável do spec do service, com o valor. Só a API recebe:
// ela guarda no cofre e grava no histórico apenas o nome.
type CapturedEnv struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// SecretCapture é o resultado de docker.secret.capture.
type SecretCapture struct {
	Service string        `json:"service"`
	Entries []CapturedEnv `json:"entries"`
	// Skipped: variáveis que já são entregues pelo Console ou apontam para /run/secrets.
	Skipped []string `json:"skipped"`
}

// captureLimit segue o máximo de chaves por importação da API.
const captureLimit = 100

// captureEnv lê as variáveis que o service recebe hoje pelo spec (o .env do
// stack) para a API importar no cofre. O valor nunca vai para log.
func captureEnv(ctx context.Context, engine swarm.Engine, input map[string]any) Outcome {
	name, err := parseService(input)
	if err != nil {
		return failed(err.Error())
	}
	service, err := engine.InspectService(ctx, name)
	if err != nil {
		return failed(serviceError(err, name))
	}
	managed := swarm.Managed(service.Spec)
	result := SecretCapture{Service: name, Entries: []CapturedEnv{}, Skipped: []string{}}
	for _, item := range swarm.SpecEnv(service.Spec) {
		key, value, ok := strings.Cut(item, "=")
		if !ok || !envNamePattern.MatchString(key) {
			continue
		}
		_, delivered := managed[swarm.Key(swarm.ModeEnv, key)]
		if delivered || strings.HasPrefix(value, swarm.SecretsDir) {
			result.Skipped = append(result.Skipped, key)
			continue
		}
		if len(result.Entries) == captureLimit {
			return failed("o service tem mais de 100 variáveis")
		}
		result.Entries = append(result.Entries, CapturedEnv{Name: key, Value: value})
	}
	return Outcome{Status: "completed", Result: result}
}
