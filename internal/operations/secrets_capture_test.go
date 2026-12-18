package operations

import (
	"context"
	"testing"
)

func TestCaptureReturnsPlainEnvAndSkipsVaultFiles(t *testing.T) {
	fake := newFakeSwarm()
	container := fake.service.Spec["TaskTemplate"].(map[string]any)["ContainerSpec"].(map[string]any)
	container["Env"] = []any{"NODE_ENV=production", "DB_PASS_FILE=/run/secrets/DB_PASS", "EMPTY="}
	out := captureEnv(context.Background(), fake, map[string]any{"service": "loja_api"})
	if out.Status != "completed" {
		t.Fatalf("status %s: %s", out.Status, out.Error)
	}
	result := out.Result.(SecretCapture)
	if len(result.Entries) != 2 || result.Entries[0].Name != "NODE_ENV" || result.Entries[0].Value != "production" {
		t.Fatalf("entries %+v", result.Entries)
	}
	if len(result.Skipped) != 1 || result.Skipped[0] != "DB_PASS_FILE" {
		t.Fatalf("skipped %+v", result.Skipped)
	}
}

func TestCaptureRejectsUnknownService(t *testing.T) {
	out := captureEnv(context.Background(), newFakeSwarm(), map[string]any{"service": "outro"})
	if out.Status != "failed" {
		t.Fatalf("esperava falha, veio %s", out.Status)
	}
}
