package connectors

import (
	"context"
	"errors"
	"testing"
)

func TestParseApplyIsClosed(t *testing.T) {
	ok := map[string]any{"key": "k", "changes": []any{
		map[string]any{"op": "hset", "field": "f", "value": "v"},
		map[string]any{"op": "zadd", "value": "m", "score": float64(2.5)},
		map[string]any{"op": "lset", "index": float64(-1), "value": "x"},
		map[string]any{"op": "expire", "ttlSec": float64(0)},
	}}
	request, err := ParseApply(ok)
	if err != nil || len(request.Changes) != 4 || request.Changes[2].Index != -1 {
		t.Fatalf("pedido válido recusado: %+v %v", request, err)
	}
	bad := []map[string]any{
		{"op": "eval", "value": "x"},
		{"op": "hset", "value": "v"},
		{"op": "hset", "field": "f"},
		{"op": "lset", "index": float64(1.5), "value": "x"},
		{"op": "expire", "ttlSec": float64(-1)},
	}
	for _, change := range bad {
		if _, err := ParseApply(map[string]any{"key": "k", "changes": []any{change}}); err == nil {
			t.Fatalf("mudança inválida aceita: %v", change)
		}
	}
	if _, err := ParseApply(map[string]any{"key": "k", "changes": []any{}}); !errors.Is(err, ErrBadChange) {
		t.Fatal("commit vazio aceito")
	}
}

func TestRedisApplyHashInOneTransaction(t *testing.T) {
	target := redisTarget(t)
	ctx := context.Background()
	_, _ = DelRedis(ctx, target, "probe:apply")
	changes := []ApplyChange{{Op: "hset", Field: "a", Value: "1"}, {Op: "hset", Field: "b", Value: "2"}, {Op: "hdel", Field: "a"}, {Op: "expire", TTL: 60}}
	result, err := ApplyRedis(ctx, target, ApplyRequest{Key: "probe:apply", Changes: changes})
	if err != nil || result.Commands != 4 {
		t.Fatalf("commit falhou: %+v %v", result, err)
	}
	value, _ := GetRedis(ctx, target, ValueRequest{Key: "probe:apply", Count: 10})
	if value.Type != "hash" || value.TTL <= 0 {
		t.Fatalf("commit gravou errado: %+v", value)
	}
	if _, err := ApplyRedis(ctx, target, ApplyRequest{Key: "probe:apply", Changes: []ApplyChange{{Op: "sadd", Value: "x"}}}); !errors.Is(err, ErrKeyChanged) {
		t.Fatalf("tipo errado não foi recusado: %v", err)
	}
	_, _ = DelRedis(ctx, target, "probe:apply")
}
