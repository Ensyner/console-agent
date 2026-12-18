package swarm

import "testing"

func TestPutFileReplacesSameTarget(t *testing.T) {
	spec := map[string]any{}
	PutFile(spec, "db", "old", "cs_a_1", "", "", 0)
	PutFile(spec, "api", "x", "cs_b_1", "1000", "1000", 0o440)
	PutFile(spec, "db", "new", "cs_a_2", "", "", 0)
	files := FileSecrets(spec)
	if files["db"] != "new" || files["api"] != "x" || len(files) != 2 {
		t.Fatalf("secrets: %v", files)
	}
	DropFile(spec, "api")
	if _, ok := FileSecrets(spec)["api"]; ok {
		t.Fatal("api deveria sair")
	}
}

func TestEnvAndManagedLabel(t *testing.T) {
	spec := map[string]any{"TaskTemplate": map[string]any{"ContainerSpec": map[string]any{"Env": []any{"A=1", "B=2"}}}}
	PutEnv(spec, "A", "9")
	DropEnv(spec, "B")
	if !EnvNames(spec)["A"] || EnvNames(spec)["B"] {
		t.Fatalf("env: %v", EnvNames(spec))
	}
	if value, _ := EnvValue(envList(spec), "A"); value != "9" {
		t.Fatalf("A=%q", value)
	}
	SetManaged(spec, map[string]string{Key(ModeEnv, "A"): "abcd1234"})
	if Managed(spec)["env:A"] != "abcd1234" {
		t.Fatal("label não gravado")
	}
	SetManaged(spec, nil)
	if len(Managed(spec)) != 0 {
		t.Fatal("label deveria sair")
	}
}

func TestDockerSecretName(t *testing.T) {
	name := DockerSecretName("7f3a91c2-1111-2222-3333-444455556666", "a1f39c2e")
	if name != "cs_7f3a91c2_a1f39c2e" {
		t.Fatal(name)
	}
	if BaseEnv("DATABASE_PASSWORD_FILE") != "DATABASE_PASSWORD" || BaseEnv("X") != "" {
		t.Fatal("BaseEnv")
	}
}

func TestPutFileDefaultsReadableByNonRootUser(t *testing.T) {
	spec := map[string]any{}
	PutFile(spec, "db", "id", "cs_a_1", "", "", 0)
	secrets := containerSpec(spec)["Secrets"].([]any)
	file := secrets[0].(map[string]any)["File"].(map[string]any)
	if file["Mode"] != uint32(0o444) || file["UID"] != "0" {
		t.Fatalf("file: %v", file)
	}
}
