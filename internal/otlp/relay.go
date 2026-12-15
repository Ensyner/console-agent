package otlp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// MaxBody acompanha o limite do Traefik na ingestão.
	MaxBody = 4 << 20
	// MaxInFlight limita a memória do repasse; acima disso responde 503 e o SDK tenta de novo.
	MaxInFlight = 32 << 20
	tracesPath  = "/v1/traces"
)

// Credential devolve a credencial do agente; vazia enquanto não houver identidade.
type Credential func() string

// Relay recebe OTLP/HTTP e repassa à ingestão do console, sem guardar em disco.
type Relay struct {
	ingestURL  string
	credential Credential
	client     *http.Client
	logger     *log.Logger

	mu       sync.Mutex
	inFlight int64
}

func NewRelay(ingestURL string, credential Credential, logger *log.Logger) *Relay {
	return &Relay{
		ingestURL:  strings.TrimRight(ingestURL, "/"),
		credential: credential,
		client:     &http.Client{Timeout: 20 * time.Second},
		logger:     logger,
	}
}

func (r *Relay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.URL.Path != tracesPath {
		http.NotFound(w, req)
		return
	}
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "método não permitido", http.StatusMethodNotAllowed)
		return
	}
	if req.ContentLength > MaxBody {
		http.Error(w, "lote maior que 4 MB", http.StatusRequestEntityTooLarge)
		return
	}
	credential := r.credential()
	if credential == "" {
		unavailable(w, "agente ainda sem identidade")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, MaxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "lote maior que 4 MB", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "corpo ilegível", http.StatusBadRequest)
		return
	}
	if !r.reserve(int64(len(body))) {
		unavailable(w, "agente ocupado")
		return
	}
	defer r.release(int64(len(body)))
	r.forward(w, req, credential, body)
}

func (r *Relay) forward(w http.ResponseWriter, req *http.Request, credential string, body []byte) {
	ctx, cancel := context.WithTimeout(req.Context(), 20*time.Second)
	defer cancel()
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, r.ingestURL+tracesPath, bytes.NewReader(body))
	if err != nil {
		unavailable(w, "ingestão indisponível")
		return
	}
	for _, name := range []string{"Content-Type", "Content-Encoding"} {
		if value := req.Header.Get(name); value != "" {
			out.Header.Set(name, value)
		}
	}
	// A credencial da app (se vier) é descartada: quem responde pela conta é o agente.
	out.Header.Set("Authorization", "Bearer "+credential)
	resp, err := r.client.Do(out)
	if err != nil {
		r.logger.Printf("otlp: repasse falhou: %v", err)
		unavailable(w, "ingestão indisponível")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		r.logger.Printf("otlp: ingestão recusou a credencial do agente (%d)", resp.StatusCode)
	}
	for _, name := range []string{"Content-Type", "Retry-After"} {
		if value := resp.Header.Get(name); value != "" {
			w.Header().Set(name, value)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 64<<10))
}

func (r *Relay) reserve(n int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inFlight+n > MaxInFlight {
		return false
	}
	r.inFlight += n
	return true
}

func (r *Relay) release(n int64) {
	r.mu.Lock()
	r.inFlight -= n
	r.mu.Unlock()
}

func unavailable(w http.ResponseWriter, msg string) {
	w.Header().Set("Retry-After", "5")
	http.Error(w, msg, http.StatusServiceUnavailable)
}

// Serve escuta em addr até o contexto acabar.
func Serve(ctx context.Context, addr string, handler http.Handler) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
