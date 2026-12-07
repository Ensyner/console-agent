package docker

import (
	"context"
	"testing"
)

func TestMissingSocketIsExplained(t *testing.T) {
	engine := NewSocket(t.TempDir() + "/ausente.sock")
	_, err := engine.ListServices(context.Background())
	if err == nil || err.Error() != "socket do Docker não encontrado" {
		t.Fatalf("erro: %v", err)
	}
	if err := engine.RestartService(context.Background(), "web"); err == nil {
		t.Fatal("reinício sem socket deveria falhar")
	}
}
