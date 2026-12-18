package docker

import (
	"encoding/json"
	"strings"
	"testing"
)

func decode(t *testing.T, raw string) any {
	t.Helper()
	var value any
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestSummarizeServicesDropsSecretsAndCountsReplicas(t *testing.T) {
	services := decode(t, `[
	  {"ID":"s1","UpdatedAt":"2026-12-11T12:00:00.123456789Z","Spec":{"Name":"web","Mode":{"Replicated":{"Replicas":3}},
	   "TaskTemplate":{"ContainerSpec":{"Image":"nginx:1.27@sha256:abc","Env":["DB_PASSWORD=segredo"],"Secrets":[{"SecretName":"db"}]}}}},
	  {"ID":"s2","Spec":{"Name":"agent","Mode":{"Global":{}},"TaskTemplate":{"ContainerSpec":{"Image":"agent:1"}}}}
	]`)
	tasks := decode(t, `[
	  {"ServiceID":"s1","Status":{"State":"running"}},
	  {"ServiceID":"s1","Status":{"State":"running"}},
	  {"ServiceID":"s1","Status":{"State":"preparing"}},
	  {"ServiceID":"s2","Status":{"State":"running"}}
	]`)
	got := summarizeServices(services, tasks)
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "segredo") || strings.Contains(string(raw), "Secret") {
		t.Fatalf("vazou dado sensível: %s", raw)
	}
	if len(got) != 2 {
		t.Fatalf("services: %+v", got)
	}
	web := got[0]
	if web.Name != "web" || web.Image != "nginx:1.27" || web.Mode != "replicated" || *web.DesiredReplicas != 3 || web.RunningReplicas != 2 {
		t.Fatalf("web: %+v", web)
	}
	if len(web.EnvKeys) != 1 || web.EnvKeys[0] != "DB_PASSWORD" {
		t.Fatalf("envKeys: %+v", web.EnvKeys)
	}
	if web.UpdatedAt != "2026-12-11T12:00:00Z" {
		t.Fatalf("updatedAt: %s", web.UpdatedAt)
	}
	agent := got[1]
	if agent.Mode != "global" || agent.DesiredReplicas != nil || agent.RunningReplicas != 1 {
		t.Fatalf("agent: %+v", agent)
	}
}

func TestSummarizeContainers(t *testing.T) {
	containers := decode(t, `[
	  {"Id":"0123456789abcdef","Names":["/web.1.xyz"],"Image":"nginx:1.27@sha256:abc","State":"running","Status":"Up 2 hours",
	   "Labels":{"com.docker.swarm.service.name":"web","SECRET":"x"},"Mounts":[{"Source":"/etc"}]},
	  "lixo"
	]`)
	got := summarizeContainers(containers)
	if len(got) != 1 {
		t.Fatalf("containers: %+v", got)
	}
	want := Container{ID: "0123456789ab", Name: "web.1.xyz", Image: "nginx:1.27", State: "running", Status: "Up 2 hours", Service: "web"}
	if got[0] != want {
		t.Fatalf("container: %+v", got[0])
	}
}

func TestSummariesAcceptUnexpectedShapes(t *testing.T) {
	if got := summarizeServices(map[string]any{}, nil); len(got) != 0 {
		t.Fatal("formato inesperado deveria virar lista vazia")
	}
	if got := summarizeContainers(nil); len(got) != 0 {
		t.Fatal("nil deveria virar lista vazia")
	}
}

func TestEnvKeysKeepsOnlyNamesWithoutRepeats(t *testing.T) {
	got := envKeys([]any{"A=1", "B=x=y", "A=2", "=semnome", "C", 3})
	if strings.Join(got, ",") != "A,B,C" {
		t.Fatalf("envKeys: %v", got)
	}
}

func TestVaultAppComesOnlyFromTheLabel(t *testing.T) {
	services := decode(t, `[
	  {"ID":"s1","Spec":{"Name":"prod_api","Labels":{"console.vault":"vivaz-api","traefik.enable":"true"},"TaskTemplate":{"ContainerSpec":{"Image":"api:1"}}}},
	  {"ID":"s2","Spec":{"Name":"prod_web","Labels":{"console.vault":"Bad Name!"},"TaskTemplate":{"ContainerSpec":{"Image":"web:1"}}}},
	  {"ID":"s3","Spec":{"Name":"other","TaskTemplate":{"ContainerSpec":{"Image":"x:1"}}}}
	]`)
	got := summarizeServices(services, nil)
	if got[0].VaultApp != "vivaz-api" || got[1].VaultApp != "" || got[2].VaultApp != "" {
		t.Fatalf("vaultApp: %+v", got)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "traefik") {
		t.Fatalf("vazou label: %s", raw)
	}
}

func TestDeclaredEnvKeepsValidNamesAndOptionalMark(t *testing.T) {
	got := declaredEnv(map[string]any{"console.env": " DB_PASS, DB_HOST?,bad name,DB_PASS,1X, JWT_SECRET "})
	want := []string{"DB_PASS", "DB_HOST?", "JWT_SECRET"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("declaredEnv: %v", got)
	}
	if len(declaredEnv(nil)) != 0 {
		t.Fatal("sem label deveria vir vazio")
	}
}
