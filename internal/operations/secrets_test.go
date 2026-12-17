package operations

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"console/agent/internal/swarm"
)

// fakeSwarm é um Swarm em memória. states é a fila de estados do update.
type fakeSwarm struct {
	service   swarm.Service
	secrets   map[string]swarm.SecretRef
	data      map[string][]byte
	states    []string
	updates   int
	rollbacks int
	tasks     []swarm.Task
}

func newFakeSwarm(states ...string) *fakeSwarm {
	return &fakeSwarm{
		service: swarm.Service{ID: "svc1", Name: "loja_api", Version: 1, Spec: map[string]any{
			"Name":         "loja_api",
			"TaskTemplate": map[string]any{"ContainerSpec": map[string]any{"Env": []any{"DATABASE_PASSWORD=antigo", "NODE_ENV=production"}}},
		}},
		secrets: map[string]swarm.SecretRef{},
		data:    map[string][]byte{},
		states:  states,
	}
}

func (f *fakeSwarm) InspectService(_ context.Context, name string) (swarm.Service, error) {
	if name != f.service.Name {
		return swarm.Service{}, swarm.ErrNotFound
	}
	copy := f.service
	raw, _ := json.Marshal(f.service.Spec)
	_ = json.Unmarshal(raw, &copy.Spec)
	if f.updates > 0 && len(f.states) > 0 {
		copy.UpdateState = f.states[0]
		copy.UpdateStartedAt = time.Now()
		if len(f.states) > 1 {
			f.states = f.states[1:]
		}
	}
	return copy, nil
}

func (f *fakeSwarm) UpdateService(_ context.Context, service swarm.Service, rollback bool) error {
	if rollback {
		f.rollbacks++
		return nil
	}
	f.updates++
	f.service.Spec = service.Spec
	f.service.Version++
	return nil
}

func (f *fakeSwarm) CreateSecret(_ context.Context, name string, data []byte, labels map[string]string) (string, error) {
	id := "id-" + name
	f.secrets[id] = swarm.SecretRef{ID: id, Name: name, Labels: labels}
	f.data[id] = data
	return id, nil
}

func (f *fakeSwarm) InspectSecret(_ context.Context, id string) (swarm.SecretRef, error) {
	return f.secrets[id], nil
}

func (f *fakeSwarm) ListManagedSecrets(context.Context) ([]swarm.SecretRef, error) {
	out := []swarm.SecretRef{}
	for _, ref := range f.secrets {
		out = append(out, ref)
	}
	return out, nil
}

func (f *fakeSwarm) RemoveSecret(_ context.Context, id string) error {
	delete(f.secrets, id)
	return nil
}

func (f *fakeSwarm) ReferencedSecretIDs(context.Context) (map[string]bool, error) {
	out := map[string]bool{}
	for _, id := range swarm.FileSecrets(f.service.Spec) {
		out[id] = true
	}
	return out, nil
}

func (f *fakeSwarm) RunningTasks(context.Context, string) ([]swarm.Task, error) { return f.tasks, nil }
func (f *fakeSwarm) NodeName(context.Context, string) (string, error)           { return "apps-1", nil }

func fastRollout(t *testing.T) {
	t.Helper()
	previous := sleep
	sleep = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { sleep = previous })
}

const secretValue = "s3nh4-que-nao-pode-vazar"

func applyInput(mode, target, fileEnv string) map[string]any {
	return map[string]any{
		"service": "loja_api",
		"bindings": []any{map[string]any{
			"bindingId": "b1", "secretId": "7f3a91c2-0000-0000-0000-000000000000",
			"mode": mode, "target": target, "fingerprint": "a1f39c2e", "fileEnv": fileEnv,
		}},
		"values": map[string]any{"b1": secretValue},
	}
}

func TestApplyFileMountsSecretAndDropsPlainEnv(t *testing.T) {
	fastRollout(t)
	engine := newFakeSwarm("updating", "completed")
	outcome := applySecrets(context.Background(), engine, applyInput("file", "database_password", "DATABASE_PASSWORD_FILE"))
	if outcome.Status != "completed" {
		t.Fatalf("desfecho: %+v", outcome)
	}
	files := swarm.FileSecrets(engine.service.Spec)
	id := files["database_password"]
	if string(engine.data[id]) != secretValue {
		t.Fatal("Docker secret não recebeu o valor")
	}
	envs := swarm.EnvNames(engine.service.Spec)
	if envs["DATABASE_PASSWORD"] || !envs["DATABASE_PASSWORD_FILE"] {
		t.Fatalf("env: %v", envs)
	}
	if swarm.Managed(engine.service.Spec)["file:database_password"] != "a1f39c2e" {
		t.Fatal("label do service sem o vínculo")
	}
	assertNoValue(t, outcome)
	rollout := outcome.Result.(SecretRollout)
	if len(rollout.Current) != 1 || rollout.Current[0].FileEnv != "DATABASE_PASSWORD_FILE" {
		t.Fatalf("current: %+v", rollout.Current)
	}
}

func TestApplyEnvAndRollbackOnPause(t *testing.T) {
	fastRollout(t)
	engine := newFakeSwarm("updating", "paused", "rollback_started", "rollback_completed")
	outcome := applySecrets(context.Background(), engine, applyInput("env", "DATABASE_PASSWORD", ""))
	if outcome.Status != "failed" || engine.rollbacks != 1 {
		t.Fatalf("esperava rollback: %+v rollbacks=%d", outcome, engine.rollbacks)
	}
	rollout := outcome.Result.(SecretRollout)
	if rollout.State != "rolled_back" || rollout.Bindings[0].Status != "failed" {
		t.Fatalf("rollout: %+v", rollout)
	}
	assertNoValue(t, outcome)
}

func TestApplyRejectsMissingValue(t *testing.T) {
	input := applyInput("file", "x", "")
	delete(input, "values")
	if outcome := applySecrets(context.Background(), newFakeSwarm(), input); outcome.Status != "failed" {
		t.Fatal("sem valor deveria falhar")
	}
	bad := applyInput("file", "../etc/passwd", "")
	if outcome := applySecrets(context.Background(), newFakeSwarm(), bad); outcome.Status != "failed" {
		t.Fatal("alvo com barra deveria falhar")
	}
}

func TestDetachRemovesAndPrunes(t *testing.T) {
	fastRollout(t)
	engine := newFakeSwarm("completed")
	applySecrets(context.Background(), engine, applyInput("file", "database_password", "DATABASE_PASSWORD_FILE"))
	outcome := detachSecrets(context.Background(), engine, map[string]any{
		"service": "loja_api",
		"remove":  []any{map[string]any{"mode": "file", "target": "database_password", "fileEnv": "DATABASE_PASSWORD_FILE"}},
	})
	if outcome.Status != "completed" {
		t.Fatalf("detach: %+v", outcome)
	}
	if len(swarm.FileSecrets(engine.service.Spec)) != 0 || len(engine.secrets) != 0 {
		t.Fatal("secret deveria sair do service e do Swarm")
	}
	if swarm.EnvNames(engine.service.Spec)["DATABASE_PASSWORD_FILE"] {
		t.Fatal("_FILE deveria sair")
	}
}

func TestVerifyReportsFingerprintAndHMAC(t *testing.T) {
	engine := newFakeSwarm()
	engine.secrets["s1"] = swarm.SecretRef{ID: "s1", Labels: map[string]string{swarm.LabelManaged: "true", swarm.LabelFingerprint: "a1f39c2e"}}
	engine.tasks = []swarm.Task{
		{ID: "task000000001xyz", Slot: 2, NodeID: "n1", State: "running", Secrets: []swarm.TaskSecret{{SecretID: "s1", Target: "db"}}, Env: []string{"API_KEY=" + secretValue}},
		{ID: "task000000002xyz", Slot: 1, NodeID: "n1", State: "running"},
	}
	challenge := strings.Repeat("ab", 16)
	outcome := verifySecrets(context.Background(), engine, map[string]any{
		"service": "loja_api", "challenge": challenge,
		"checks": []any{
			map[string]any{"bindingId": "f", "mode": "file", "target": "db"},
			map[string]any{"bindingId": "e", "mode": "env", "target": "API_KEY"},
		},
	})
	if outcome.Status != "completed" {
		t.Fatalf("verify: %+v", outcome)
	}
	result := outcome.Result.(SecretVerify)
	if result.Replicas[0].Slot != 1 || result.Replicas[0].Checks[0].Kind != CheckMissing {
		t.Fatalf("réplica 1: %+v", result.Replicas[0])
	}
	second := result.Replicas[1].Checks
	if second[0].Kind != CheckFingerprint || second[0].Value != "a1f39c2e" || second[1].Kind != CheckHMAC || len(second[1].Value) != 64 {
		t.Fatalf("réplica 2: %+v", second)
	}
	assertNoValue(t, outcome)
}

func assertNoValue(t *testing.T, outcome Outcome) {
	t.Helper()
	raw, _ := json.Marshal(outcome)
	if strings.Contains(string(raw), secretValue) {
		t.Fatalf("o valor vazou no resultado: %s", raw)
	}
}
