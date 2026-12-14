package core

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"console/agent/internal/config"
	"console/agent/internal/enrollment"
	"console/agent/internal/host"
	"console/agent/internal/plane"
)

func TestRunStopsWhenContextIsCanceled(t *testing.T) {
	var output bytes.Buffer
	runner := Runner{
		config: config.Config{
			ControlPlaneURL:   "http://localhost:3001",
			DataDir:           t.TempDir(),
			HeartbeatInterval: time.Hour,
		},
		logger: log.New(&output, "", 0),
		collect: func(string) host.Snapshot {
			return host.Snapshot{CPUCount: 2, CollectedAt: time.Now().UTC()}
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := runner.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(output.Bytes(), []byte("identidade=ausente")) {
		t.Fatalf("log: %s", output.String())
	}
}

func statusRunner(t *testing.T, status int, token string, withIdentity bool) (Runner, *bytes.Buffer, func()) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	}))
	var output bytes.Buffer
	dir := t.TempDir()
	if withIdentity {
		if err := enrollment.Save(dir, enrollment.Identity{AgentID: "agt-1", Credential: "cred"}); err != nil {
			t.Fatal(err)
		}
	}
	runner := Runner{
		config: config.Config{
			ControlPlaneURL:   server.URL,
			EnrollmentToken:   token,
			DataDir:           dir,
			HeartbeatInterval: time.Hour,
		},
		logger:  log.New(&output, "", 0),
		collect: func(string) host.Snapshot { return host.Snapshot{CPUCount: 1} },
		plane:   plane.New(server.URL),
		started: time.Now(),
	}
	return runner, &output, server.Close
}

func TestTransientFailureKeepsRunning(t *testing.T) {
	runner, output, stop := statusRunner(t, http.StatusBadGateway, "", true)
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := runner.Run(ctx); err != nil {
		t.Fatalf("erro de rede não pode encerrar o agente: %v", err)
	}
	if !strings.Contains(output.String(), "ciclo falhou") {
		t.Fatalf("log: %s", output.String())
	}
}

func TestRevokedCredentialIsFatal(t *testing.T) {
	runner, _, stop := statusRunner(t, http.StatusUnauthorized, "", true)
	defer stop()
	var fatal *FatalError
	if err := runner.Run(context.Background()); !errors.As(err, &fatal) {
		t.Fatalf("esperava FatalError, veio %v", err)
	}
}

func TestRefusedEnrollmentTokenIsFatal(t *testing.T) {
	runner, output, stop := statusRunner(t, http.StatusBadRequest, "token-secreto", false)
	defer stop()
	var fatal *FatalError
	if err := runner.Run(context.Background()); !errors.As(err, &fatal) {
		t.Fatalf("esperava FatalError, veio %v", err)
	}
	if strings.Contains(output.String()+fatal.Error(), "token-secreto") {
		t.Fatal("token apareceu no log ou no erro")
	}
}
