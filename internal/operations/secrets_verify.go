package operations

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"sort"

	"console/agent/internal/swarm"
)

// ReplicaCheck é o que uma réplica usa para um vínculo, sem o valor:
// impressão do Docker secret (arquivo) ou HMAC com o desafio (variável).
type ReplicaCheck struct {
	BindingID string `json:"bindingId"`
	Kind      string `json:"kind"`
	Value     string `json:"value,omitempty"`
}

// ReplicaReport é uma réplica em execução.
type ReplicaReport struct {
	Task   string         `json:"task"`
	Slot   int            `json:"slot"`
	Node   string         `json:"node"`
	State  string         `json:"state"`
	Checks []ReplicaCheck `json:"checks"`
}

// SecretVerify é o resultado de docker.secret.verify.
type SecretVerify struct {
	Service  string            `json:"service"`
	Managed  map[string]string `json:"managed"`
	Replicas []ReplicaReport   `json:"replicas"`
}

// Kinds de ReplicaCheck.
const (
	CheckFingerprint = "fingerprint" // arquivo de um Docker secret do Console
	CheckExternal    = "external"    // arquivo de um Docker secret de fora
	CheckHMAC        = "hmac"        // variável, HMAC(desafio, valor)
	CheckMissing     = "missing"     // a réplica não recebe o vínculo
)

// verifySecrets lê o que cada réplica em execução recebeu. Vale para réplicas
// de todos os nós: o manager vê o spec de todas as tasks.
func verifySecrets(ctx context.Context, engine swarm.Engine, input map[string]any) Outcome {
	name, err := parseService(input)
	if err != nil {
		return failed(err.Error())
	}
	checks, challenge, err := parseChecks(input)
	if err != nil {
		return failed(err.Error())
	}
	service, err := engine.InspectService(ctx, name)
	if err != nil {
		return failed(serviceError(err, name))
	}
	tasks, err := engine.RunningTasks(ctx, name)
	if err != nil {
		return failed(err.Error())
	}
	nodes := map[string]string{}
	secrets := map[string]swarm.SecretRef{}
	result := SecretVerify{Service: name, Managed: swarm.Managed(service.Spec), Replicas: []ReplicaReport{}}
	for _, task := range tasks {
		node, known := nodes[task.NodeID]
		if !known {
			node, _ = engine.NodeName(ctx, task.NodeID)
			nodes[task.NodeID] = node
		}
		report := ReplicaReport{Task: shortID(task.ID), Slot: task.Slot, Node: node, State: task.State}
		for _, check := range checks {
			report.Checks = append(report.Checks, inspectCheck(ctx, engine, secrets, task, check, challenge))
		}
		result.Replicas = append(result.Replicas, report)
	}
	sort.Slice(result.Replicas, func(i, j int) bool { return result.Replicas[i].Slot < result.Replicas[j].Slot })
	return Outcome{Status: "completed", Result: result}
}

func inspectCheck(ctx context.Context, engine swarm.Engine, cache map[string]swarm.SecretRef, task swarm.Task, check Check, challenge string) ReplicaCheck {
	out := ReplicaCheck{BindingID: check.BindingID, Kind: CheckMissing}
	if check.Mode == swarm.ModeEnv {
		if value, ok := swarm.EnvValue(task.Env, check.Target); ok {
			mac := hmac.New(sha256.New, []byte(challenge))
			mac.Write([]byte(value))
			out.Kind, out.Value = CheckHMAC, hex.EncodeToString(mac.Sum(nil))
		}
		return out
	}
	for _, secret := range task.Secrets {
		if secret.Target != check.Target {
			continue
		}
		ref, known := cache[secret.SecretID]
		if !known {
			ref, _ = engine.InspectSecret(ctx, secret.SecretID)
			cache[secret.SecretID] = ref
		}
		if fingerprint := ref.Labels[swarm.LabelFingerprint]; ref.Labels[swarm.LabelManaged] == "true" && fingerprint != "" {
			out.Kind, out.Value = CheckFingerprint, fingerprint
		} else {
			out.Kind = CheckExternal
		}
		return out
	}
	return out
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
