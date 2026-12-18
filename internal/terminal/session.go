// Package terminal liga um shell num container ao Console (plano 06). O
// agente disca um WebSocket para a API (conexão de saída, como o resto) e
// repassa bytes. Nada do que é digitado vai para log ou disco.
package terminal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strings"
	"time"

	"golang.org/x/net/websocket"

	"console/agent/internal/docker"
)

// MaxSession é o teto de vida de uma sessão no agente, além do da API.
const MaxSession = time.Hour

// Docker é o que o terminal usa do motor.
type Docker interface {
	ResolveContainer(ctx context.Context, container, service string) (string, error)
	OpenShell(ctx context.Context, container string) (*docker.ExecStream, error)
	OpenHostShell(ctx context.Context) (*docker.ExecStream, error)
	ResizeShell(ctx context.Context, id string, cols, rows int) error
}

// Request é a entrada da operação terminal.session.open.
type Request struct {
	SessionID string
	Token     string
	Container string
	Service   string
	// Host pede o shell da máquina em vez de um container.
	Host bool
}

var (
	sessionPattern = regexp.MustCompile(`^[0-9a-fA-F-]{36}$`)
	namePattern    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)
)

// ParseRequest valida a entrada vinda da API.
func ParseRequest(input map[string]any) (Request, error) {
	request := Request{}
	request.SessionID, _ = input["sessionId"].(string)
	request.Token, _ = input["token"].(string)
	request.Container, _ = input["container"].(string)
	request.Service, _ = input["service"].(string)
	request.Host, _ = input["host"].(bool)
	if !sessionPattern.MatchString(request.SessionID) || request.Token == "" {
		return request, errors.New("sessão de terminal inválida")
	}
	if request.Host {
		request.Container, request.Service = "", ""
		return request, nil
	}
	target := request.Container
	if target == "" {
		target = request.Service
	}
	if !namePattern.MatchString(target) || strings.Contains(target, "..") {
		return request, errors.New("container inválido")
	}
	return request, nil
}

// SocketURL monta o endereço do socket do agente a partir do control plane.
func SocketURL(controlPlane, sessionID string) (string, error) {
	base, err := url.Parse(controlPlane)
	if err != nil || base.Host == "" {
		return "", errors.New("control plane inválido")
	}
	switch base.Scheme {
	case "https":
		base.Scheme = "wss"
	case "http":
		base.Scheme = "ws"
	default:
		return "", errors.New("control plane inválido")
	}
	base.Path = strings.TrimRight(base.Path, "/") + "/terminal/agent"
	base.RawQuery = url.Values{"session": {sessionID}}.Encode()
	return base.String(), nil
}

// Open abre o shell e o socket e deixa a sessão rodando em segundo plano.
// Devolve quando os dois lados estão de pé, para que a falha volte na
// operação.
func Open(engine Docker, controlPlane, credential string, request Request) (map[string]any, error) {
	// O shell do host pode precisar baixar a imagem auxiliar na primeira vez.
	limit := 20 * time.Second
	if request.Host {
		limit = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	container := "host"
	if !request.Host {
		resolved, err := engine.ResolveContainer(ctx, request.Container, request.Service)
		if err != nil {
			return nil, err
		}
		container = resolved
	}
	location, err := SocketURL(controlPlane, request.SessionID)
	if err != nil {
		return nil, err
	}
	config, err := websocket.NewConfig(location, controlPlane)
	if err != nil {
		return nil, err
	}
	config.Header.Set("Authorization", "Bearer "+credential)
	config.Header.Set("X-Terminal-Token", request.Token)
	socket, err := config.DialContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("não conectou ao Console para o terminal")
	}
	var shell *docker.ExecStream
	if request.Host {
		shell, err = engine.OpenHostShell(ctx)
	} else {
		shell, err = engine.OpenShell(ctx, container)
	}
	if err != nil {
		_ = socket.Close()
		return nil, err
	}
	go pump(engine, socket, shell)
	return map[string]any{"container": container}, nil
}

type frame struct {
	data []byte
	text bool
}

var frameCodec = websocket.Codec{
	Marshal: func(v any) ([]byte, byte, error) {
		f := v.(frame)
		if f.text {
			return f.data, websocket.TextFrame, nil
		}
		return f.data, websocket.BinaryFrame, nil
	},
	Unmarshal: func(data []byte, payloadType byte, v any) error {
		f := v.(*frame)
		f.data = data
		f.text = payloadType == websocket.TextFrame
		return nil
	},
}

// pump repassa bytes nos dois sentidos até um lado fechar.
func pump(engine Docker, socket *websocket.Conn, shell *docker.ExecStream) {
	ctx, cancel := context.WithTimeout(context.Background(), MaxSession)
	defer cancel()
	defer socket.Close()
	defer shell.Close()
	go func() {
		<-ctx.Done()
		_ = socket.Close()
		_ = shell.Close()
	}()

	// Saída do shell → Console.
	go func() {
		defer cancel()
		buffer := make([]byte, 32*1024)
		for {
			n, err := shell.Read(buffer)
			if n > 0 {
				if sendErr := frameCodec.Send(socket, frame{data: append([]byte(nil), buffer[:n]...)}); sendErr != nil {
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					_ = frameCodec.Send(socket, frame{data: []byte(`{"type":"exit"}`), text: true})
				}
				return
			}
		}
	}()

	// Console → shell (teclas) e tamanho da tela.
	for {
		var in frame
		if err := frameCodec.Receive(socket, &in); err != nil {
			return
		}
		if in.text {
			var control struct {
				Type string
				Cols int
				Rows int
			}
			if json.Unmarshal(in.data, &control) == nil && control.Type == "resize" && control.Cols > 0 && control.Rows > 0 {
				_ = engine.ResizeShell(ctx, shell.ID, control.Cols, control.Rows)
			}
			continue
		}
		if _, err := shell.Write(in.data); err != nil {
			return
		}
	}
}
