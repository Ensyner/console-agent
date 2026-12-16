package connectors

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// MaxKafkaSeeds limita a lista de bootstrap.
const MaxKafkaSeeds = 16

// Mecanismos SASL aceitos (plano 14). Vazio é sem SASL.
const (
	KafkaSASLPlain       = "PLAIN"
	KafkaSASLScramSHA256 = "SCRAM-SHA-256"
	KafkaSASLScramSHA512 = "SCRAM-SHA-512"
)

var (
	// ErrKafkaBroker é o broker anunciado pelo cluster fora da lista de
	// bootstrap: o agente não disca para endereço que a conexão não cadastrou.
	ErrKafkaBroker = errors.New("o cluster anunciou um broker fora da lista de bootstrap; cadastre todos os brokers na conexão")
	ErrKafkaSASL   = errors.New("mecanismo SASL não suportado")
)

// KafkaSeeds lê a lista de bootstrap: `host` ou `host:porta`, separados por
// vírgula. Sem porta, vale a porta da conexão.
func (t Target) KafkaSeeds() ([]string, error) {
	seeds := []string{}
	for _, entry := range strings.Split(t.Host, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		host, port := entry, strconv.Itoa(t.Port)
		if h, p, err := net.SplitHostPort(entry); err == nil {
			host, port = h, p
		} else if strings.Count(entry, ":") > 1 {
			host = strings.Trim(entry, "[]") // IPv6 sem porta
		}
		number, err := strconv.Atoi(port)
		if host == "" || strings.ContainsAny(host, "/@ ") || err != nil || number < 1 || number > 65535 {
			return nil, ErrBadTarget
		}
		seeds = append(seeds, net.JoinHostPort(host, port))
	}
	if len(seeds) == 0 || len(seeds) > MaxKafkaSeeds {
		return nil, ErrBadTarget
	}
	return seeds, nil
}

// kafkaOptions monta o cliente só com o alvo fixo. O dialer recusa broker
// anunciado em host que não está no bootstrap (ADR-006: o alvo é fixo), e é
// ele quem abre o TLS. Sem grupo de consumo e sem commit em nenhum caminho.
func kafkaOptions(t Target, extra ...kgo.Opt) ([]kgo.Opt, error) {
	seeds, err := t.KafkaSeeds()
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, seed := range seeds {
		host, _, _ := net.SplitHostPort(seed)
		allowed[strings.ToLower(host)] = true
	}
	dialer := &net.Dialer{Timeout: ConnectTimeout}
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if err != nil || !allowed[strings.ToLower(host)] {
			return nil, ErrKafkaBroker
		}
		if !t.TLS {
			return dialer.DialContext(ctx, network, address)
		}
		tlsDialer := &tls.Dialer{NetDialer: dialer, Config: &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}}
		return tlsDialer.DialContext(ctx, network, address)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(seeds...),
		kgo.Dialer(dial),
		kgo.ClientID("console-agent"),
		kgo.RequestRetries(1),
		kgo.RetryTimeout(ConnectTimeout),
		kgo.MetadataMinAge(time.Second),
	}
	switch t.SASLMechanism {
	case "":
	case KafkaSASLPlain:
		opts = append(opts, kgo.SASL(plain.Auth{User: t.Username, Pass: t.Secret}.AsMechanism()))
	case KafkaSASLScramSHA256:
		opts = append(opts, kgo.SASL(scram.Auth{User: t.Username, Pass: t.Secret}.AsSha256Mechanism()))
	case KafkaSASLScramSHA512:
		opts = append(opts, kgo.SASL(scram.Auth{User: t.Username, Pass: t.Secret}.AsSha512Mechanism()))
	default:
		return nil, ErrKafkaSASL
	}
	return append(opts, extra...), nil
}

func connectKafka(t Target, extra ...kgo.Opt) (*kgo.Client, error) {
	opts, err := kafkaOptions(t, extra...)
	if err != nil {
		return nil, err
	}
	return kgo.NewClient(opts...)
}

// PingKafka lê a metadata (brokers e controlador) e adivinha a versão pelo
// ApiVersions do primeiro broker.
func PingKafka(ctx context.Context, t Target) (PingResult, error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	client, err := connectKafka(t)
	if err != nil {
		return PingResult{}, err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	metadata, err := admin.BrokerMetadata(ctx)
	if err != nil {
		return PingResult{}, err
	}
	version := "Kafka"
	if versions, err := admin.ApiVersions(ctx); err == nil {
		versions.Each(func(v kadm.BrokerApiVersions) {
			if version == "Kafka" && v.Err == nil {
				version = "Kafka " + kafkaVersion(v.VersionGuess())
			}
		})
	}
	brokers := fmt.Sprintf("%d broker", len(metadata.Brokers))
	if len(metadata.Brokers) != 1 {
		brokers += "s"
	}
	detail := version + " · " + brokers
	if metadata.Controller >= 0 {
		detail += fmt.Sprintf(" · controlador %d", metadata.Controller)
	}
	return PingResult{Version: detail, LatencyMs: time.Since(started).Milliseconds()}, nil
}

// "v3.9" vira "3.9"; "between v3.8 and v3.9" fica como veio.
func kafkaVersion(guess string) string {
	if strings.HasPrefix(guess, "v") && !strings.Contains(guess, " ") {
		return guess[1:]
	}
	return guess
}

// kafkaTopicName: as regras do Kafka (até 249 de [a-zA-Z0-9._-]).
func kafkaTopicName(name string) error {
	if name == "" || len(name) > 249 || name == "." || name == ".." {
		return ErrKafkaBadTopic
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-') {
			return ErrKafkaBadTopic
		}
	}
	return nil
}

// ErrKafkaBadTopic é o nome de tópico fora das regras do Kafka.
var ErrKafkaBadTopic = errors.New("nome de tópico inválido")

func sortedPartitions[T any](values map[int32]T) []int32 {
	keys := make([]int32, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}
