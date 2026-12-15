package otlp

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestRelay(t *testing.T, credential string, ingest http.HandlerFunc) *Relay {
	t.Helper()
	server := httptest.NewServer(ingest)
	t.Cleanup(server.Close)
	return NewRelay(server.URL+"/", func() string { return credential }, log.New(io.Discard, "", 0))
}

func TestRelayRepassaComCredencialDoAgente(t *testing.T) {
	var got *http.Request
	var body []byte
	relay := newTestRelay(t, "cred-agente", func(w http.ResponseWriter, r *http.Request) {
		got = r
		body, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader("lote"))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Authorization", "Bearer chave-da-app")
	req.Header.Set("X-Console-Account-Id", "forjado")
	rec := httptest.NewRecorder()
	relay.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if got.URL.Path != "/v1/traces" || string(body) != "lote" {
		t.Fatalf("repasse errado: %s %q", got.URL.Path, body)
	}
	if got.Header.Get("Authorization") != "Bearer cred-agente" {
		t.Fatalf("credencial errada: %q", got.Header.Get("Authorization"))
	}
	if got.Header.Get("Content-Encoding") != "gzip" || got.Header.Get("X-Console-Account-Id") != "" {
		t.Fatal("cabeçalhos repassados errados")
	}
}

func TestRelayRecusas(t *testing.T) {
	relay := newTestRelay(t, "cred", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	cases := []struct {
		method, path string
		body         []byte
		want         int
	}{
		{http.MethodPost, "/v1/metrics", []byte("x"), http.StatusNotFound},
		{http.MethodGet, "/v1/traces", nil, http.StatusMethodNotAllowed},
		{http.MethodPost, "/v1/traces", bytes.Repeat([]byte("a"), MaxBody+1), http.StatusRequestEntityTooLarge},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		relay.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, bytes.NewReader(c.body)))
		if rec.Code != c.want {
			t.Errorf("%s %s: esperava %d, veio %d", c.method, c.path, c.want, rec.Code)
		}
	}
}

func TestRelaySemIdentidadeEIngestaoFora(t *testing.T) {
	relay := newTestRelay(t, "", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	rec := httptest.NewRecorder()
	relay.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader("x")))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("sem identidade: %d", rec.Code)
	}

	down := NewRelay("http://127.0.0.1:1", func() string { return "c" }, log.New(io.Discard, "", 0))
	rec = httptest.NewRecorder()
	down.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader("x")))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("ingestão fora: %d", rec.Code)
	}
}

func TestRelayDevolveStatusDaIngestao(t *testing.T) {
	relay := newTestRelay(t, "cred", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	rec := httptest.NewRecorder()
	relay.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader("x")))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "30" {
		t.Fatalf("esperava 429 com Retry-After, veio %d", rec.Code)
	}
}

func TestRelayLimitaMemoria(t *testing.T) {
	relay := NewRelay("http://x", func() string { return "c" }, log.New(io.Discard, "", 0))
	if !relay.reserve(MaxInFlight) || relay.reserve(1) {
		t.Fatal("limite de memória não respeitado")
	}
	relay.release(MaxInFlight)
	if !relay.reserve(1) {
		t.Fatal("liberação não devolveu espaço")
	}
}
