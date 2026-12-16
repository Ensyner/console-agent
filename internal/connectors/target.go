// Package connectors abre a conexão com o banco ou broker do cliente a partir
// do host da VPS (ADR-006). O alvo e o segredo chegam na operação, ficam só
// em memória e nunca vão para log, erro ou disco.
package connectors

import (
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"
)

// Limites do plano 09.
const (
	ConnectTimeout = 5 * time.Second
	CommandTimeout = 15 * time.Second
)

// Target é o alvo fixo da conexão, gravado na API por quem tem secrets.manage.
type Target struct {
	Kind     string
	Host     string
	Port     int
	Database string
	Username string
	TLS      bool
	Secret   string
	// AuthSource é o banco de autenticação do Mongo (plano 13). Vazio usa o
	// padrão do driver: o banco da conexão ou admin.
	AuthSource string
	// SASLMechanism é o mecanismo SASL do Kafka (plano 14): PLAIN,
	// SCRAM-SHA-256 ou SCRAM-SHA-512. Vazio é sem SASL.
	SASLMechanism string
}

// ErrBadTarget é o pedido sem alvo válido; não abre socket.
var ErrBadTarget = errors.New("conexão sem alvo válido")

// ParseTarget lê `connection` e `secret` do input entregue pela API.
func ParseTarget(input map[string]any, kind string) (Target, error) {
	raw, ok := input["connection"].(map[string]any)
	if !ok {
		return Target{}, ErrBadTarget
	}
	target := Target{
		Kind:     stringOf(raw["kind"]),
		Host:     stringOf(raw["host"]),
		Port:     intOf(raw["port"]),
		Database: stringOf(raw["database"]),
		Username: stringOf(raw["username"]),
		TLS:      raw["tls"] == true,
		Secret:   stringOf(input["secret"]),
	}
	if kind == "mongo" {
		target.AuthSource = stringOf(raw["authSource"])
	}
	if kind == "kafka" {
		target.SASLMechanism = stringOf(raw["saslMechanism"])
	}
	if target.Kind != kind || target.Host == "" || target.Port < 1 || target.Port > 65535 {
		return Target{}, ErrBadTarget
	}
	return target, nil
}

func (t Target) Address() string {
	host := t.Host
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("%s:%d", host, t.Port)
}

// Scrub tira do texto do erro tudo que identifica o alvo: segredo, usuário,
// host e porta. O que sobra vai para a API como mensagem de falha.
func Scrub(err error, t Target) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	values := []string{t.Secret, t.Address(), t.Username, t.Host}
	if t.Kind == "kafka" {
		// Bootstrap é lista: cada host e host:porta sai do texto.
		if seeds, err := t.KafkaSeeds(); err == nil {
			for _, seed := range seeds {
				host, _, _ := net.SplitHostPort(seed)
				values = append(values, seed, host)
			}
		}
	}
	// O mais longo primeiro: "host:porta" antes de "host".
	sort.Slice(values, func(i, j int) bool { return len(values[i]) > len(values[j]) })
	for _, value := range values {
		if len(value) >= 3 {
			message = strings.ReplaceAll(message, value, "***")
		}
	}
	if len(message) > 500 {
		message = message[:500]
	}
	return message
}

func stringOf(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}

func intOf(value any) int {
	switch number := value.(type) {
	case float64:
		return int(number)
	case int:
		return number
	default:
		return 0
	}
}
