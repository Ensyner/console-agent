package plane

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"console/agent/internal/host"
)

type Client struct {
	baseURL string
	http    *http.Client
	// waitHTTP segura o long-poll: a API responde em até 25 s.
	waitHTTP *http.Client
}

type Enrolled struct {
	AgentID    string `json:"agentId"`
	Credential string `json:"credential"`
}

type PendingOperation struct {
	ID         string         `json:"id"`
	Name       string         `json:"name"`
	Input      map[string]any `json:"input"`
	DeadlineAt time.Time      `json:"deadlineAt"`
}

type Report struct {
	Status string `json:"status"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// StatusError é uma resposta fora de 2xx. Não carrega o corpo, que pode ter segredo.
type StatusError struct {
	Code int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("control plane respondeu %d", e.Code)
}

// Permanent diz se repetir o mesmo pedido não adianta: 4xx, exceto 408 e 429.
func (e *StatusError) Permanent() bool {
	return e.Code >= 400 && e.Code < 500 && e.Code != 408 && e.Code != 429
}

func New(baseURL string) *Client {
	return &Client{
		baseURL:  strings.TrimRight(baseURL, "/"),
		http:     &http.Client{Timeout: 15 * time.Second},
		waitHTTP: &http.Client{Timeout: 40 * time.Second},
	}
}

func (c *Client) Enroll(ctx context.Context, token string) (Enrolled, error) {
	var enrolled Enrolled
	err := c.call(ctx, http.MethodPost, "/agent-enroll", "", map[string]string{"token": token}, &enrolled)
	if err != nil {
		return Enrolled{}, err
	}
	if enrolled.AgentID == "" || enrolled.Credential == "" {
		return Enrolled{}, fmt.Errorf("resposta de enrollment incompleta")
	}
	return enrolled, nil
}

// Delivery é a resposta do heartbeat e do canal rápido: operações novas e
// IDs de operações já entregues que devem ser cortadas. API antiga não manda
// `cancel`.
type Delivery struct {
	Operations []PendingOperation `json:"operations"`
	Cancel     []string           `json:"cancel"`
}

func (c *Client) Heartbeat(ctx context.Context, credential, version string, uptimeSec int, snapshot host.Snapshot) (Delivery, error) {
	body := map[string]any{
		"version":         version,
		"uptimeSec":       uptimeSec,
		"cpuCount":        snapshot.CPUCount,
		"collectedAt":     snapshot.CollectedAt.UTC().Format(time.RFC3339),
		"memoryUsedRatio": nil,
		"diskUsedRatio":   nil,
	}
	if snapshot.MemoryKnown {
		body["memoryUsedRatio"] = snapshot.MemoryUsedRatio
	}
	if snapshot.DiskKnown {
		body["diskUsedRatio"] = snapshot.DiskUsedRatio
	}
	var response Delivery
	if err := c.call(ctx, http.MethodPost, "/agent-heartbeat", credential, body, &response); err != nil {
		return Delivery{}, err
	}
	return response, nil
}

// Wait é o canal rápido (ADR-006): a API segura o pedido até haver operação
// para este servidor ou até o prazo dela, e responde no formato do heartbeat.
func (c *Client) Wait(ctx context.Context, credential string) (Delivery, error) {
	var response Delivery
	if err := c.do(ctx, c.waitHTTP, http.MethodPost, "/agent-operations/wait", credential, map[string]any{}, &response); err != nil {
		return Delivery{}, err
	}
	return response, nil
}

func (c *Client) Report(ctx context.Context, credential, operationID string, report Report) error {
	path := "/agent-operations/" + operationID + "/result"
	return c.call(ctx, http.MethodPost, path, credential, report, nil)
}

func (c *Client) call(ctx context.Context, method, path, credential string, body any, out any) error {
	return c.do(ctx, c.http, method, path, credential, body, out)
}

func (c *Client) do(ctx context.Context, client *http.Client, method, path, credential string, body any, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	if credential != "" {
		request.Header.Set("Authorization", "Bearer "+credential)
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("control plane indisponível")
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &StatusError{Code: response.StatusCode}
	}
	if out == nil || len(payload) == 0 {
		return nil
	}
	return json.Unmarshal(payload, out)
}

// SecretDrift avisa a API que um deploy de fora mexeu nos vínculos de um
// service (plano 17): o que o agente reanexou sozinho e o que precisa de
// nova entrega (variáveis, que o agente não guarda).
type SecretDrift struct {
	Service    string   `json:"service"`
	Reattached []string `json:"reattached"`
	Missing    []string `json:"missing"`
}

func (c *Client) ReportSecretDrift(ctx context.Context, credential string, drift SecretDrift) error {
	return c.call(ctx, http.MethodPost, "/agent-secret-drift", credential, drift, nil)
}
