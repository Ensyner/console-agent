package operations

import (
	"context"
	"errors"
	"fmt"
	"time"

	"console/agent/internal/swarm"
)

// Prazos do rolling update. Variáveis para os testes.
var (
	rolloutTimeout  = 4 * time.Minute
	rolloutPoll     = 2 * time.Second
	rolloutNoStatus = 20 * time.Second
	sleep           = func(ctx context.Context, d time.Duration) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
			return nil
		}
	}
)

// Delivered é o que o service passou a receber do Console. Vai no resultado
// e no arquivo local do agente; não tem valor.
type Delivered struct {
	Mode         string `json:"mode"`
	Target       string `json:"target"`
	Fingerprint  string `json:"fingerprint"`
	DockerSecret string `json:"dockerSecret,omitempty"`
	SecretID     string `json:"dockerSecretId,omitempty"`
	FileEnv      string `json:"fileEnv,omitempty"`
}

// BindingOutcome é o desfecho de um vínculo.
type BindingOutcome struct {
	BindingID    string `json:"bindingId"`
	Status       string `json:"status"`
	Fingerprint  string `json:"fingerprint"`
	DockerSecret string `json:"dockerSecret,omitempty"`
}

// SecretRollout é o resultado de apply e detach.
type SecretRollout struct {
	Service    string           `json:"service"`
	State      string           `json:"state"`
	Message    string           `json:"message,omitempty"`
	DurationMs int64            `json:"durationMs"`
	Bindings   []BindingOutcome `json:"bindings,omitempty"`
	Current    []Delivered      `json:"current"`
}

// applySecrets cria os Docker secrets, troca as referências no spec e
// acompanha o rolling update. Falhou: volta o service e apaga o que criou.
func applySecrets(ctx context.Context, engine swarm.Engine, input map[string]any) Outcome {
	name, err := parseService(input)
	if err != nil {
		return failed(err.Error())
	}
	bindings, err := parseBindings(input)
	if err != nil {
		return failed(err.Error())
	}
	started := time.Now()
	service, err := engine.InspectService(ctx, name)
	if err != nil {
		return failed(serviceError(err, name))
	}
	managed := swarm.Managed(service.Spec)
	files := swarm.FileSecrets(service.Spec)
	created := []string{}
	outcomes := make([]BindingOutcome, 0, len(bindings))
	for _, binding := range bindings {
		outcome := BindingOutcome{BindingID: binding.BindingID, Status: "applied", Fingerprint: binding.Fingerprint}
		switch binding.Mode {
		case swarm.ModeFile:
			secretName := swarm.DockerSecretName(binding.SecretID, binding.Fingerprint)
			id, err := engine.CreateSecret(ctx, secretName, []byte(binding.Value), map[string]string{
				swarm.LabelManaged:     "true",
				swarm.LabelSecret:      binding.SecretID,
				swarm.LabelFingerprint: binding.Fingerprint,
			})
			if err != nil {
				return failed("não foi possível criar o Docker secret: " + err.Error())
			}
			if files[binding.Target] != id {
				created = append(created, id)
			}
			swarm.PutFile(service.Spec, binding.Target, id, secretName, binding.UID, binding.GID, binding.FileMode)
			if binding.FileEnv != "" {
				swarm.PutEnv(service.Spec, binding.FileEnv, swarm.SecretsDir+binding.Target)
				if base := swarm.BaseEnv(binding.FileEnv); base != "" {
					swarm.DropEnv(service.Spec, base)
				}
			}
			outcome.DockerSecret = secretName
		case swarm.ModeEnv:
			swarm.PutEnv(service.Spec, binding.Target, binding.Value)
		}
		managed[swarm.Key(binding.Mode, binding.Target)] = binding.Fingerprint
		outcomes = append(outcomes, outcome)
	}
	swarm.SetManaged(service.Spec, managed)
	rollout := rollOut(ctx, engine, service, started)
	rollout.Bindings = outcomes
	if rollout.State != "completed" {
		for index := range rollout.Bindings {
			rollout.Bindings[index].Status = "failed"
		}
		for _, id := range created {
			_ = engine.RemoveSecret(ctx, id)
		}
	}
	return finishRollout(ctx, engine, name, rollout)
}

// detachSecrets tira referências e variáveis e o alvo do label.
func detachSecrets(ctx context.Context, engine swarm.Engine, input map[string]any) Outcome {
	name, err := parseService(input)
	if err != nil {
		return failed(err.Error())
	}
	removals, err := parseRemovals(input)
	if err != nil {
		return failed(err.Error())
	}
	started := time.Now()
	service, err := engine.InspectService(ctx, name)
	if errors.Is(err, swarm.ErrNotFound) {
		pruneManaged(ctx, engine)
		return Outcome{Status: "completed", Result: SecretRollout{Service: name, State: "gone", Current: []Delivered{}}}
	}
	if err != nil {
		return failed(serviceError(err, name))
	}
	managed := swarm.Managed(service.Spec)
	for _, removal := range removals {
		switch removal.Mode {
		case swarm.ModeFile:
			swarm.DropFile(service.Spec, removal.Target)
			if removal.FileEnv != "" {
				swarm.DropEnv(service.Spec, removal.FileEnv)
			}
		case swarm.ModeEnv:
			swarm.DropEnv(service.Spec, removal.Target)
		}
		delete(managed, swarm.Key(removal.Mode, removal.Target))
	}
	swarm.SetManaged(service.Spec, managed)
	return finishRollout(ctx, engine, name, rollOut(ctx, engine, service, started))
}

func finishRollout(ctx context.Context, engine swarm.Engine, name string, rollout SecretRollout) Outcome {
	pruneManaged(ctx, engine)
	rollout.Current = currentDeliveries(ctx, engine, name)
	if rollout.State != "completed" {
		return Outcome{Status: "failed", Result: rollout, Error: rollout.Message}
	}
	return Outcome{Status: "completed", Result: rollout}
}

// rollOut grava o spec e espera o Swarm terminar. Pausou: pede rollback.
func rollOut(ctx context.Context, engine swarm.Engine, service swarm.Service, started time.Time) SecretRollout {
	rollout := SecretRollout{Service: service.Name}
	before := time.Now().Add(-time.Second)
	if err := engine.UpdateService(ctx, service, false); err != nil {
		rollout.State = "failed"
		rollout.Message = "Docker recusou a atualização: " + err.Error()
		return rollout
	}
	deadline := time.Now().Add(rolloutTimeout)
	rolledBack := false
	for {
		if err := sleep(ctx, rolloutPoll); err != nil {
			rollout.State = "failed"
			rollout.Message = "operação interrompida durante o rolling update"
			break
		}
		current, err := engine.InspectService(ctx, service.Name)
		if err != nil {
			rollout.State = "failed"
			rollout.Message = serviceError(err, service.Name)
			break
		}
		fresh := !current.UpdateStartedAt.IsZero() && current.UpdateStartedAt.After(before)
		if !fresh {
			if time.Since(before) > rolloutNoStatus {
				rollout.State = "completed" // sem réplicas para atualizar
				break
			}
			continue
		}
		state := current.UpdateState
		if state == "completed" && !rolledBack {
			rollout.State = "completed"
			break
		}
		if state == "paused" && !rolledBack {
			rolledBack = true
			rollout.Message = rolloutFailure(current.UpdateMessage)
			if err := engine.UpdateService(ctx, current, true); err != nil {
				rollout.State = "failed"
				break
			}
			before = time.Now().Add(-time.Second)
			continue
		}
		if state == "rollback_started" {
			rolledBack = true
			if rollout.Message == "" {
				rollout.Message = rolloutFailure(current.UpdateMessage)
			}
			continue
		}
		if state == "rollback_completed" || state == "rollback_paused" || (rolledBack && state == "completed") {
			rollout.State = "rolled_back"
			if rollout.Message == "" {
				rollout.Message = rolloutFailure(current.UpdateMessage)
			}
			break
		}
		if time.Now().After(deadline) {
			rollout.State = "failed"
			rollout.Message = fmt.Sprintf("rolling update não terminou em %s", rolloutTimeout)
			break
		}
	}
	rollout.DurationMs = time.Since(started).Milliseconds()
	return rollout
}

func rolloutFailure(message string) string {
	if len(message) > 200 {
		message = message[:200]
	}
	if message == "" {
		return "réplica nova não subiu; o service voltou ao valor anterior"
	}
	return "réplica nova não subiu (" + message + "); o service voltou ao valor anterior"
}

// pruneManaged apaga os Docker secrets do Console que nenhum service usa.
// O Docker recusa apagar secret em uso; esses ficam para a próxima.
func pruneManaged(ctx context.Context, engine swarm.Engine) {
	managed, err := engine.ListManagedSecrets(ctx)
	if err != nil {
		return
	}
	used, err := engine.ReferencedSecretIDs(ctx)
	if err != nil {
		return
	}
	for _, secret := range managed {
		if !used[secret.ID] {
			_ = engine.RemoveSecret(ctx, secret.ID)
		}
	}
}

// currentDeliveries lê do spec o que o Console entrega hoje ao service.
func currentDeliveries(ctx context.Context, engine swarm.Engine, name string) []Delivered {
	service, err := engine.InspectService(ctx, name)
	if err != nil {
		return []Delivered{}
	}
	return Deliveries(service.Spec)
}

// Deliveries monta a lista a partir do label e das referências do spec.
func Deliveries(spec map[string]any) []Delivered {
	files := swarm.FileSecrets(spec)
	envs := swarm.EnvNames(spec)
	out := []Delivered{}
	for key, fingerprint := range swarm.Managed(spec) {
		mode, target := splitKey(key)
		item := Delivered{Mode: mode, Target: target, Fingerprint: fingerprint}
		if mode == swarm.ModeFile {
			item.SecretID = files[target]
			item.DockerSecret = secretNameIn(spec, target)
			item.FileEnv = fileEnvFor(spec, envs, target)
		}
		out = append(out, item)
	}
	return out
}

func splitKey(key string) (string, string) {
	for index := range key {
		if key[index] == ':' {
			return key[:index], key[index+1:]
		}
	}
	return "", key
}

func secretNameIn(spec map[string]any, target string) string {
	task, _ := spec["TaskTemplate"].(map[string]any)
	container, _ := task["ContainerSpec"].(map[string]any)
	list, _ := container["Secrets"].([]any)
	for _, item := range list {
		entry, _ := item.(map[string]any)
		file, _ := entry["File"].(map[string]any)
		if file["Name"] == target {
			name, _ := entry["SecretName"].(string)
			return name
		}
	}
	return ""
}

func fileEnvFor(spec map[string]any, envs map[string]bool, target string) string {
	task, _ := spec["TaskTemplate"].(map[string]any)
	container, _ := task["ContainerSpec"].(map[string]any)
	raw, _ := container["Env"].([]any)
	for _, item := range raw {
		text, _ := item.(string)
		for name := range envs {
			if text == name+"="+swarm.SecretsDir+target {
				return name
			}
		}
	}
	return ""
}

func serviceError(err error, name string) string {
	if errors.Is(err, swarm.ErrNotFound) {
		return "service " + name + " não existe neste Swarm"
	}
	return err.Error()
}
