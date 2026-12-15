package plane

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"console/agent/internal/host"
)

func TestEnrollAndHeartbeat(t *testing.T) {
	var seenAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent-enroll":
			body, _ := io.ReadAll(r.Body)
			if string(body) == "" || r.Header.Get("Authorization") != "" {
				t.Errorf("enrollment mal formado")
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"agentId":"a1","credential":"cred-1"}`))
		case "/agent-heartbeat":
			seenAuth = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"operations":[{"id":"op-1","name":"host.metrics.read","input":{},"deadlineAt":"2026-12-11T12:05:00.000Z"}],"cancel":["op-0"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := New(server.URL)
	enrolled, err := client.Enroll(context.Background(), "token-unico")
	if err != nil {
		t.Fatal(err)
	}
	if enrolled.Credential != "cred-1" {
		t.Fatalf("credential: %s", enrolled.Credential)
	}
	delivery, err := client.Heartbeat(context.Background(), enrolled.Credential, "dev", 3, host.Snapshot{
		CPUCount:    2,
		CollectedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if seenAuth != "Bearer cred-1" {
		t.Fatalf("auth: %s", seenAuth)
	}
	ops := delivery.Operations
	if len(delivery.Cancel) != 1 || delivery.Cancel[0] != "op-0" {
		t.Fatalf("cancelamentos: %+v", delivery.Cancel)
	}
	if len(ops) != 1 || ops[0].Name != "host.metrics.read" {
		t.Fatalf("operações: %+v", ops)
	}
	if !ops[0].DeadlineAt.Equal(time.Date(2026, 12, 11, 12, 5, 0, 0, time.UTC)) {
		t.Fatalf("prazo: %v", ops[0].DeadlineAt)
	}
}

func TestEnrollHidesTokenOnFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"token":"nao-repetir"}`))
	}))
	defer server.Close()

	_, err := New(server.URL).Enroll(context.Background(), "segredo-do-token")
	if err == nil {
		t.Fatal("esperava erro")
	}
	if strings.Contains(err.Error(), "segredo-do-token") {
		t.Fatalf("erro vazou o token: %s", err.Error())
	}
}

func TestStatusErrorPermanent(t *testing.T) {
	for code, permanent := range map[int]bool{400: true, 401: true, 404: true, 409: true, 408: false, 429: false, 500: false, 502: false} {
		if (&StatusError{Code: code}).Permanent() != permanent {
			t.Fatalf("%d: esperava permanente=%v", code, permanent)
		}
	}
}
