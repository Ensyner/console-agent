package connectors

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// SetRequest é o SET de uma chave. O valor chega só na entrega ao agente.
type SetRequest struct {
	Key   string
	Value string
	TTL   int
	Mode  string
}

// ParseSet lê `key`, `value` (até 512 KB), `ttlSec` (0 sem prazo) e `mode`
// ("", "nx" ou "xx").
func ParseSet(input map[string]any) (SetRequest, error) {
	key, err := ParseKey(input)
	if err != nil {
		return SetRequest{}, err
	}
	value, ok := input["value"].(string)
	if !ok || len(value) > MaxSetValue {
		return SetRequest{}, ErrBadValue
	}
	ttl := intOf(input["ttlSec"])
	if ttl < 0 || ttl > MaxTTLSeconds {
		return SetRequest{}, ErrBadTTL
	}
	mode, _ := input["mode"].(string)
	if mode != "" && mode != "nx" && mode != "xx" {
		return SetRequest{}, ErrBadMode
	}
	return SetRequest{Key: key, Value: value, TTL: ttl, Mode: mode}, nil
}

// ExpireRequest define o TTL. TTL 0 é PERSIST (tira o prazo).
type ExpireRequest struct {
	Key string
	TTL int
}

func ParseExpire(input map[string]any) (ExpireRequest, error) {
	key, err := ParseKey(input)
	if err != nil {
		return ExpireRequest{}, err
	}
	ttl := intOf(input["ttlSec"])
	if ttl < 0 || ttl > MaxTTLSeconds {
		return ExpireRequest{}, ErrBadTTL
	}
	return ExpireRequest{Key: key, TTL: ttl}, nil
}

// WriteResult diz se o comando mudou algo. Nunca devolve o valor.
type WriteResult struct {
	Applied    bool  `json:"applied"`
	DurationMs int64 `json:"durationMs"`
}

// SetRedis chama SET com argumentos tipados: nunca monta comando de texto.
func SetRedis(ctx context.Context, t Target, req SetRequest) (WriteResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (WriteResult, error) {
		started := time.Now()
		args := redis.SetArgs{Mode: map[string]string{"nx": "NX", "xx": "XX"}[req.Mode]}
		if req.TTL > 0 {
			args.TTL = time.Duration(req.TTL) * time.Second
		}
		status, err := client.SetArgs(ctx, req.Key, req.Value, args).Result()
		if err == redis.Nil {
			// NX/XX não atendido: nada gravado.
			return WriteResult{Applied: false, DurationMs: time.Since(started).Milliseconds()}, nil
		}
		if err != nil {
			return WriteResult{}, err
		}
		return WriteResult{Applied: status == "OK", DurationMs: time.Since(started).Milliseconds()}, nil
	})
}

// ExpireRedis chama EXPIRE, ou PERSIST quando o TTL é 0.
func ExpireRedis(ctx context.Context, t Target, req ExpireRequest) (WriteResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (WriteResult, error) {
		started := time.Now()
		var applied bool
		var err error
		if req.TTL == 0 {
			applied, err = client.Persist(ctx, req.Key).Result()
		} else {
			applied, err = client.Expire(ctx, req.Key, time.Duration(req.TTL)*time.Second).Result()
		}
		if err != nil {
			return WriteResult{}, err
		}
		return WriteResult{Applied: applied, DurationMs: time.Since(started).Milliseconds()}, nil
	})
}

// DelRedis apaga uma chave literal. DEL não aceita padrão.
func DelRedis(ctx context.Context, t Target, key string) (WriteResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (WriteResult, error) {
		started := time.Now()
		deleted, err := client.Del(ctx, key).Result()
		if err != nil {
			return WriteResult{}, err
		}
		return WriteResult{Applied: deleted == 1, DurationMs: time.Since(started).Milliseconds()}, nil
	})
}
