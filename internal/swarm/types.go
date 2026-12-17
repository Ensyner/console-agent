// Package swarm tem o que o agente sabe do Swarm para entregar segredos de
// aplicação (plano 17, ADR-008): tipos, a porta para o Docker e as edições
// puras do spec de um service. Nada aqui guarda ou registra valor.
package swarm

import (
	"context"
	"errors"
	"strings"
	"time"
)

// Labels que o Console grava no Docker. Nenhum carrega valor.
const (
	LabelManaged     = "console.managed"
	LabelSecret      = "console.secret"
	LabelFingerprint = "console.fingerprint"
	// LabelBindings fica no service: JSON de "file:<alvo>"/"env:<alvo>" → impressão.
	LabelBindings = "console.secrets"
)

// Modos de entrega.
const (
	ModeFile = "file"
	ModeEnv  = "env"
)

// SecretsDir é onde o Swarm monta os arquivos de secret no container.
const SecretsDir = "/run/secrets/"

// Service é o recorte de `GET /services/{id}` que a entrega usa.
type Service struct {
	ID      string
	Name    string
	Version int
	Spec    map[string]any
	// UpdateState é o estado do último rolling update ("" quando nunca houve).
	UpdateState     string
	UpdateStartedAt time.Time
	UpdateMessage   string
}

// Task é uma réplica em execução.
type Task struct {
	ID      string
	Slot    int
	NodeID  string
	State   string
	Secrets []TaskSecret
	Env     []string
}

// TaskSecret é um secret montado numa task.
type TaskSecret struct {
	SecretID string
	Target   string
}

// SecretRef é um Docker secret, sem o conteúdo (a API do Docker não devolve).
type SecretRef struct {
	ID     string
	Name   string
	Labels map[string]string
}

// Engine é o que a entrega pede ao Docker. docker.Engine implementa.
type Engine interface {
	InspectService(ctx context.Context, name string) (Service, error)
	UpdateService(ctx context.Context, service Service, rollback bool) error
	CreateSecret(ctx context.Context, name string, data []byte, labels map[string]string) (string, error)
	InspectSecret(ctx context.Context, id string) (SecretRef, error)
	ListManagedSecrets(ctx context.Context) ([]SecretRef, error)
	RemoveSecret(ctx context.Context, id string) error
	ReferencedSecretIDs(ctx context.Context) (map[string]bool, error)
	RunningTasks(ctx context.Context, service string) ([]Task, error)
	NodeName(ctx context.Context, id string) (string, error)
}

// Binding é um vínculo como chega da API. Value só existe em memória.
type Binding struct {
	BindingID   string
	SecretID    string
	Mode        string
	Target      string
	Fingerprint string
	Value       string
	FileEnv     string
	UID         string
	GID         string
	FileMode    uint32
}

// Key é a chave do vínculo no label do service.
func Key(mode, target string) string { return mode + ":" + target }

// DockerSecretName é estável para o mesmo segredo e valor: repetir a entrega
// reaproveita o secret em vez de criar outro.
func DockerSecretName(secretID, fingerprint string) string {
	id := strings.ReplaceAll(secretID, "-", "")
	if len(id) > 8 {
		id = id[:8]
	}
	fp := strings.NewReplacer("·", "", "-", "", ".", "").Replace(fingerprint)
	return "cs_" + id + "_" + fp
}

// ErrNotFound é o 404 do Docker (service ou secret que não existe).
var ErrNotFound = errors.New("não encontrado no Docker")
