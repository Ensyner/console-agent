package connectors

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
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
	// Contexto cancelado (consulta cancelada ou prazo) manda o CancelRequest
	// ao Postgres na hora, em vez de só derrubar o socket: o servidor para a
	// instrução em vez de rodar até o statement_timeout.
	config.BuildContextWatcherHandler = func(pgConn *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.CancelRequestContextWatcherHandler{Conn: pgConn, DeadlineDelay: 2 * time.Second}
	}
	return pgx.ConnectConfig(ctx, config)
}

// PingRedis faz PING e lê a versão em INFO server.
func PingRedis(ctx context.Context, t Target) (PingResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (PingResult, error) {
		started := time.Now()
		if err := client.Ping(ctx).Err(); err != nil {
			return PingResult{}, err
		}
		info, err := client.Info(ctx, "server").Result()
		if err != nil {
			return PingResult{}, err
		}
		return PingResult{Version: "Redis " + infoField(info, "redis_version"), LatencyMs: time.Since(started).Milliseconds()}, nil
	})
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
	case "mysql":
		return PingMySQL(ctx, t)
	case "mongo":
		return PingMongo(ctx, t)
	case "kafka":
		return PingKafka(ctx, t)
	default:
		return PingResult{}, fmt.Errorf("tipo de conexão sem adaptador")
	}
}
