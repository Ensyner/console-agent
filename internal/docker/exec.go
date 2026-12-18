package docker

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Exec do terminal (plano 06): um shell com TTY dentro de um container
// local. A conexão é sequestrada (Upgrade: tcp) e vira um fluxo cru.

// shellCommand prefere bash e cai para sh.
var shellCommand = []string{"/bin/sh", "-c", "if command -v bash >/dev/null 2>&1; then exec bash -l; else exec sh -l; fi"}

// ExecStream é o shell aberto: lê a saída, escreve a entrada.
type ExecStream struct {
	ID     string
	conn   net.Conn
	reader *bufio.Reader
	// cleanup roda uma vez ao fechar (ex.: derrubar o container do shell do host).
	cleanup func()
	once    sync.Once
}

func (s *ExecStream) Read(p []byte) (int, error)  { return s.reader.Read(p) }
func (s *ExecStream) Write(p []byte) (int, error) { return s.conn.Write(p) }

// Close fecha o fluxo e roda a limpeza uma única vez.
func (s *ExecStream) Close() error {
	err := s.conn.Close()
	s.once.Do(func() {
		if s.cleanup != nil {
			s.cleanup()
		}
	})
	return err
}

// ResolveContainer acha o container local de um service (a primeira réplica
// rodando neste nó) ou confere que o container pedido existe e está rodando.
func (e *Engine) ResolveContainer(ctx context.Context, container, service string) (string, error) {
	if container == "" {
		filter := url.QueryEscape(`{"service":["` + service + `"],"desired-state":["running"]}`)
		tasks, err := e.get(ctx, "/v1.41/tasks?filters="+filter)
		if err != nil {
			return "", err
		}
		for _, task := range asList(tasks) {
			status, _ := task["Status"].(map[string]any)
			containerStatus, _ := status["ContainerStatus"].(map[string]any)
			id := asString(containerStatus["ContainerID"])
			if asString(status["State"]) == "running" && id != "" && e.runningHere(ctx, id) {
				return short(id), nil
			}
		}
		return "", fmt.Errorf("nenhuma réplica de %s rodando neste servidor", service)
	}
	if !e.runningHere(ctx, container) {
		return "", fmt.Errorf("container não está rodando neste servidor")
	}
	return container, nil
}

func (e *Engine) runningHere(ctx context.Context, id string) bool {
	payload, err := e.object(ctx, "/v1.41/containers/"+url.PathEscape(id)+"/json")
	if err != nil {
		return false
	}
	state, _ := payload["State"].(map[string]any)
	running, _ := state["Running"].(bool)
	return running
}

// OpenShell cria o exec e devolve o fluxo já iniciado.
func (e *Engine) OpenShell(ctx context.Context, container string) (*ExecStream, error) {
	return e.openExec(ctx, container, shellCommand, nil)
}

func (e *Engine) openExec(ctx context.Context, container string, command, env []string) (*ExecStream, error) {
	body, _ := json.Marshal(map[string]any{
		"AttachStdin":  true,
		"AttachStdout": true,
		"AttachStderr": true,
		"Tty":          true,
		"Cmd":          command,
		"Env":          append([]string{"TERM=xterm-256color", "COLORTERM=truecolor"}, env...),
	})
	status, raw, err := e.call(ctx, http.MethodPost, "/v1.41/containers/"+url.PathEscape(container)+"/exec", body)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if status >= 300 {
		return nil, swarmError(status, raw)
	}
	var created struct{ Id string }
	if err := json.Unmarshal(raw, &created); err != nil || created.Id == "" {
		return nil, fmt.Errorf("docker não criou o exec")
	}
	return e.attach(ctx, created.Id)
}

func (e *Engine) attach(ctx context.Context, id string) (*ExecStream, error) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "unix", e.socket)
	if err != nil {
		return nil, fmt.Errorf("docker indisponível")
	}
	payload := `{"Detach":false,"Tty":true}`
	request := strings.Join([]string{
		"POST /v1.41/exec/" + url.PathEscape(id) + "/start HTTP/1.1",
		"Host: docker",
		"Content-Type: application/json",
		"Connection: Upgrade",
		"Upgrade: tcp",
		fmt.Sprintf("Content-Length: %d", len(payload)),
		"", payload,
	}, "\r\n")
	if _, err := io.WriteString(conn, request); err != nil {
		conn.Close()
		return nil, err
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if response.StatusCode != http.StatusSwitchingProtocols && response.StatusCode != http.StatusOK {
		conn.Close()
		return nil, fmt.Errorf("docker respondeu %d ao iniciar o shell", response.StatusCode)
	}
	return &ExecStream{ID: id, conn: conn, reader: reader}, nil
}

// ResizeShell ajusta o tamanho do TTY do exec.
func (e *Engine) ResizeShell(ctx context.Context, id string, cols, rows int) error {
	path := fmt.Sprintf("/v1.41/exec/%s/resize?h=%d&w=%d", url.PathEscape(id), rows, cols)
	status, raw, err := e.call(ctx, http.MethodPost, path, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return swarmError(status, raw)
	}
	return nil
}
