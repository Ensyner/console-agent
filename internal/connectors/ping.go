package connectors

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

// PingResult é o que volta para a API: versão e latência. Nada do cliente.
type PingResult struct {
	Version   string `json:"version"`
	LatencyMs int64  `json:"latencyMs"`
}

// PingPostgres conecta, roda `SELECT version()` e fecha.
func PingPostgres(ctx context.Context, t Target) (PingResult, error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	conn, err := connectPostgres(ctx, t)
	if err != nil {
		return PingResult{}, err
	}
	defer conn.Close(context.Background())
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		return PingResult{}, err
	}
	return PingResult{Version: shortVersion(version), LatencyMs: time.Since(started).Milliseconds()}, nil
}

// connectPostgres abre uma conexão só com o alvo fixo: sem fallback, sem
// variáveis de ambiente PG*, com prazo de conexão curto.
func connectPostgres(ctx context.Context, t Target) (*pgx.Conn, error) {
	config, err := pgx.ParseConfig("")
	if err != nil {
		return nil, err
	}
	config.Host = t.Host
	config.Port = uint16(t.Port)
	config.Database = t.Database
	config.User = t.Username
	config.Password = t.Secret
	config.ConnectTimeout = ConnectTimeout
	config.RuntimeParams = map[string]string{"application_name": "console-agent"}
	if t.TLS {
		config.TLSConfig = &tls.Config{ServerName: t.Host, MinVersion: tls.VersionTLS12}
	} else {
		config.TLSConfig = nil
	}
	config.Fallbacks = nil
	return pgx.ConnectConfig(ctx, config)
}

// PingRedis faz PING e lê a versão em INFO server.
func PingRedis(ctx context.Context, t Target) (PingResult, error) {
	db := 0
	if t.Database != "" {
		parsed, err := strconv.Atoi(t.Database)
		if err != nil || parsed < 0 || parsed > 15 {
			return PingResult{}, ErrBadTarget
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
	client := redis.NewClient(options)
	defer client.Close()

	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return PingResult{}, err
	}
	info, err := client.Info(ctx, "server").Result()
	if err != nil {
		return PingResult{}, err
	}
	return PingResult{Version: "Redis " + infoField(info, "redis_version"), LatencyMs: time.Since(started).Milliseconds()}, nil
}

// "PostgreSQL 16.4 (Debian ...) on x86_64..." vira "PostgreSQL 16.4".
func shortVersion(full string) string {
	fields := strings.Fields(full)
	if len(fields) >= 2 {
		return fields[0] + " " + fields[1]
	}
	return full
}

func infoField(info, key string) string {
	for _, line := range strings.Split(info, "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), key+":"); ok {
			return value
		}
	}
	return "?"
}

// Ping despacha pelo tipo. Tipo sem adaptador é erro de catálogo.
func Ping(ctx context.Context, t Target) (PingResult, error) {
	switch t.Kind {
	case "postgres":
		return PingPostgres(ctx, t)
	case "redis":
		return PingRedis(ctx, t)
	default:
		return PingResult{}, fmt.Errorf("tipo de conexão sem adaptador")
	}
}
