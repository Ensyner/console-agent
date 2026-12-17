package core

import (
	"testing"

	"console/agent/internal/operations"
	"console/agent/internal/swarm"
)

func TestDriftAfterOutsideDeploy(t *testing.T) {
	expected := []operations.Delivered{
		{Mode: "file", Target: "db", Fingerprint: "a1", SecretID: "s1", DockerSecret: "cs_x_a1", FileEnv: "DB_FILE"},
		{Mode: "env", Target: "API_KEY", Fingerprint: "b2"},
	}
	// stack deploy de fora: spec sem secret, sem label, com a variável antiga.
	spec := map[string]any{"TaskTemplate": map[string]any{"ContainerSpec": map[string]any{"Env": []any{"DB=velha", "API_KEY=velha"}}}}
	drift := driftOf(spec, expected)
	if len(drift.Reattached) != 1 || drift.Reattached[0] != "file:db" || len(drift.Missing) != 1 {
		t.Fatalf("drift: %+v", drift)
	}
	reattach(spec, expected)
	if swarm.FileSecrets(spec)["db"] != "s1" || swarm.EnvNames(spec)["DB"] || !swarm.EnvNames(spec)["DB_FILE"] {
		t.Fatalf("reanexo incompleto: %v", spec)
	}
	again := driftOf(spec, expected)
	if len(again.Reattached) != 0 || len(again.Missing) != 1 {
		t.Fatalf("depois do reanexo: %+v", again)
	}
}

func TestDeliveryStoreRoundTrip(t *testing.T) {
	store := newDeliveryStore(t.TempDir())
	store.set("api", []operations.Delivered{{Mode: "file", Target: "db"}})
	if got := store.get("api"); len(got) != 1 || got[0].Target != "db" {
		t.Fatalf("get: %+v", got)
	}
	store.set("api", nil)
	if len(store.get("api")) != 0 {
		t.Fatal("deveria limpar")
	}
	release := store.hold("api")
	if !store.isBusy("api") {
		t.Fatal("hold")
	}
	release()
	if store.isBusy("api") {
		t.Fatal("release")
	}
}
