package docker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Shell da máquina (não de um container). O agente roda sem privilégios e
// isolado pelo systemd, então não abre o shell direto: pede ao Docker (que já
// é root na VPS) um container auxiliar com o PID do host e entra nos
// namespaces do processo 1 com nsenter. O resultado é um shell de root no
// host, como `sudo -i` por SSH. O container some quando a sessão fecha.

// HostShellImage traz o nsenter (util-linux faz parte do Debian mínimo).
const HostShellImage = "debian:bookworm-slim"

// HostShellLabel marca os containers auxiliares do shell do host.
const HostShellLabel = "console.terminal"

var hostShellCommand = []string{
	"nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
	"/bin/sh", "-c", "cd ~ 2>/dev/null; if command -v bash >/dev/null 2>&1; then exec bash -l; else exec sh -l; fi",
}

// OpenHostShell sobe o container auxiliar e abre o shell no host.
func (e *Engine) OpenHostShell(ctx context.Context) (*ExecStream, error) {
	if err := e.ensureImage(ctx, HostShellImage); err != nil {
		return nil, err
	}
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	name := "console-host-shell-" + hex.EncodeToString(suffix)
	body, _ := json.Marshal(map[string]any{
		"Image":  HostShellImage,
		"Cmd":    []string{"sleep", "3600"},
		"Labels": map[string]string{HostShellLabel: "host"},
		"HostConfig": map[string]any{
			"Privileged":  true,
			"PidMode":     "host",
			"NetworkMode": "host",
			"AutoRemove":  true,
		},
	})
	status, raw, err := e.call(ctx, http.MethodPost, "/v1.41/containers/create?name="+url.QueryEscape(name), body)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, swarmError(status, raw)
	}
	var created struct{ Id string }
	if err := json.Unmarshal(raw, &created); err != nil || created.Id == "" {
		return nil, fmt.Errorf("docker não criou o container do shell")
	}
	remove := func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _, _ = e.call(stop, http.MethodDelete, "/v1.41/containers/"+created.Id+"?force=true", nil)
	}
	if status, raw, err := e.call(ctx, http.MethodPost, "/v1.41/containers/"+created.Id+"/start", nil); err != nil || status >= 300 {
		remove()
		if err != nil {
			return nil, err
		}
		return nil, swarmError(status, raw)
	}
	stream, err := e.openExec(ctx, created.Id, hostShellCommand, []string{"HOME=/root"})
	if err != nil {
		remove()
		return nil, err
	}
	stream.cleanup = remove
	return stream, nil
}

// ensureImage baixa a imagem quando ela ainda não está na VPS.
func (e *Engine) ensureImage(ctx context.Context, ref string) error {
	status, _, err := e.call(ctx, http.MethodGet, "/v1.41/images/"+url.PathEscape(ref)+"/json", nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		return nil
	}
	image, tag := splitImageRef(ref)
	path := "/v1.41/images/create?fromImage=" + url.QueryEscape(image) + "&tag=" + url.QueryEscape(tag)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://docker"+path, nil)
	if err != nil {
		return err
	}
	// O download pode passar do prazo das chamadas curtas: vale o do contexto.
	puller := *e.http
	puller.Timeout = 0
	response, err := puller.Do(request)
	if err != nil {
		return fmt.Errorf("não baixou a imagem %s", ref)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode >= 300 {
		return fmt.Errorf("não baixou a imagem %s (%d)", ref, response.StatusCode)
	}
	return nil
}

func splitImageRef(ref string) (string, string) {
	for i := len(ref) - 1; i >= 0 && ref[i] != '/'; i-- {
		if ref[i] == ':' {
			return ref[:i], ref[i+1:]
		}
	}
	return ref, "latest"
}
