package connectors

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// Limites do plano 11.
const (
	DefaultScanCount = 100
	MaxScanCount     = 500
	// MaxScanRounds limita as voltas de SCAN por página: com padrão raro num
	// banco grande, a página volta curta com o cursor em vez de varrer tudo.
	MaxScanRounds   = 20
	MaxPatternBytes = 256
	MaxKeyBytes     = 1024
	DefaultItems    = 100
	MaxItems        = 500
	MaxStringBytes  = 64 << 10
	MaxItemBytes    = 4096
	MaxSetValue     = 512 << 10
	MaxTTLSeconds   = 10 * 365 * 24 * 3600
)

var (
	ErrBadKey     = errors.New("chave vazia ou longa demais")
	ErrBadPattern = errors.New("padrão vazio ou longo demais")
	ErrBadValue   = errors.New("valor ausente ou maior que 512 KB")
	ErrBadTTL     = errors.New("TTL fora do intervalo")
	ErrBadMode    = errors.New("modo do SET inválido")
	ErrBadSection = errors.New("seção do INFO fora da lista")
)

// InfoSections é a lista fechada de seções do INFO. "" é o INFO padrão.
var InfoSections = map[string]struct{}{
	"": {}, "server": {}, "clients": {}, "memory": {}, "persistence": {},
	"stats": {}, "replication": {}, "cpu": {}, "keyspace": {},
}

// redisClient abre um cliente de uma conexão só, sem retry, com os prazos do
// plano 09. O banco é o número gravado na conexão.
func redisClient(t Target) (*redis.Client, error) {
	db := 0
	if t.Database != "" {
		parsed, err := strconv.Atoi(t.Database)
		if err != nil || parsed < 0 || parsed > 15 {
			return nil, ErrBadTarget
		}
		db = parsed
	}
	options := &redis.Options{
		Addr:         t.Address(),
		Username:     t.Username,
		Password:     t.Secret,
		DB:           db,
		DialTimeout:  ConnectTimeout,
		ReadTimeout:  CommandTimeout,
		WriteTimeout: CommandTimeout,
		MaxRetries:   -1,
		PoolSize:     1,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialer := &net.Dialer{Timeout: ConnectTimeout}
			return dialer.DialContext(ctx, network, addr)
		},
	}
	if t.TLS {
		options.TLSConfig = &tls.Config{ServerName: t.Host, MinVersion: tls.VersionTLS12}
		options.Dialer = nil
	}
	return redis.NewClient(options), nil
}

// withRedis abre o cliente, roda `run` com prazo e fecha.
func withRedis[T any](ctx context.Context, t Target, run func(context.Context, *redis.Client) (T, error)) (T, error) {
	var zero T
	client, err := redisClient(t)
	if err != nil {
		return zero, err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout+ConnectTimeout)
	defer cancel()
	return run(ctx, client)
}

// ParseKey lê `key`: não vazia, até 1 KB. Nunca é padrão: DEL e GET usam a
// chave literal.
func ParseKey(input map[string]any) (string, error) {
	key, _ := input["key"].(string)
	if key == "" || len(key) > MaxKeyBytes {
		return "", ErrBadKey
	}
	return key, nil
}

func clampCount(value any, fallback, max int) int {
	count := intOf(value)
	if count < 1 {
		return fallback
	}
	if count > max {
		return max
	}
	return count
}

// cursorOf lê o cursor numérico do SCAN/HSCAN/SSCAN; texto inválido vira 0.
func cursorOf(value any) uint64 {
	text, _ := value.(string)
	cursor, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0
	}
	return cursor
}

// clip corta um valor em `max` bytes sem partir caractere UTF-8.
func clip(value string, max int) (string, bool) {
	if len(value) <= max {
		return value, false
	}
	cut := value[:max]
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut, true
}

// ScanRequest é uma página do navegador de chaves.
type ScanRequest struct {
	Match  string
	Cursor uint64
	Count  int
}

// ParseScan lê `match` (padrão `*`), `cursor` e `count` (até 500).
func ParseScan(input map[string]any) (ScanRequest, error) {
	match, _ := input["match"].(string)
	if match == "" {
		match = "*"
	}
	if len(match) > MaxPatternBytes {
		return ScanRequest{}, ErrBadPattern
	}
	return ScanRequest{
		Match:  match,
		Cursor: cursorOf(input["cursor"]),
		Count:  clampCount(input["count"], DefaultScanCount, MaxScanCount),
	}, nil
}

// KeyInfo é uma linha da lista: nome, tipo e TTL em segundos (-1 sem TTL).
type KeyInfo struct {
	Key  string `json:"key"`
	Type string `json:"type"`
	TTL  int64  `json:"ttl"`
}

// ScanResult é a página. Cursor "0" é o fim da varredura.
type ScanResult struct {
	Keys       []KeyInfo `json:"keys"`
	Cursor     string    `json:"cursor"`
	DurationMs int64     `json:"durationMs"`
}

// ScanRedis anda com SCAN (nunca KEYS) até juntar `Count` chaves, chegar ao
// fim ou dar MaxScanRounds voltas. Cada volta pede COUNT limitado, então o
// Redis não fica preso num banco grande. COUNT é dica para o Redis: a
// página pode passar um pouco de `Count`, mas nunca pula chave.
func ScanRedis(ctx context.Context, t Target, req ScanRequest) (ScanResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (ScanResult, error) {
		started := time.Now()
		cursor := req.Cursor
		keys := []string{}
		for round := 0; round < MaxScanRounds && len(keys) < req.Count; round++ {
			batch, next, err := client.Scan(ctx, cursor, req.Match, int64(req.Count-len(keys))).Result()
			if err != nil {
				return ScanResult{}, err
			}
			keys = append(keys, batch...)
			cursor = next
			if cursor == 0 {
				break
			}
		}
		out := ScanResult{Keys: make([]KeyInfo, 0, len(keys)), Cursor: strconv.FormatUint(cursor, 10)}
		if len(keys) > 0 {
			pipe := client.Pipeline()
			types := make([]*redis.StatusCmd, len(keys))
			ttls := make([]*redis.DurationCmd, len(keys))
			for index, key := range keys {
				types[index] = pipe.Type(ctx, key)
				ttls[index] = pipe.TTL(ctx, key)
			}
			if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
				return ScanResult{}, err
			}
			for index, key := range keys {
				kind := types[index].Val()
				if kind == "none" {
					continue // expirou entre o SCAN e o TYPE
				}
				out.Keys = append(out.Keys, KeyInfo{Key: key, Type: kind, TTL: ttlSeconds(ttls[index].Val())})
			}
		}
		out.DurationMs = time.Since(started).Milliseconds()
		return out, nil
	})
}

// ttlSeconds converte o TTL do go-redis: -1 sem prazo, -2 não existe.
func ttlSeconds(value time.Duration) int64 {
	if value < 0 {
		return int64(value)
	}
	return int64(value / time.Second)
}
