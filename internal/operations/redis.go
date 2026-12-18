package operations

import (
	"context"
	"errors"

	"console/agent/internal/connectors"
)

// redisOperation roda uma operação Redis do catálogo (plano 11). Cada nome
// chama um método tipado do go-redis. O "Novo comando" do console só aceita a
// lista fechada de redis_command.go: sem KEYS, FLUSH*, EVAL nem CONFIG.
func redisOperation(ctx context.Context, name string, input map[string]any) Outcome {
	target, err := connectors.ParseTarget(input, "redis")
	if err != nil {
		return failed(err.Error())
	}
	result, err := runRedis(ctx, name, target, input)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

func runRedis(ctx context.Context, name string, target connectors.Target, input map[string]any) (any, error) {
	switch name {
	case RedisScan:
		request, err := connectors.ParseScan(input)
		if err != nil {
			return nil, err
		}
		return connectors.ScanRedis(ctx, target, request)
	case RedisGet:
		request, err := connectors.ParseValue(input)
		if err != nil {
			return nil, err
		}
		return connectors.GetRedis(ctx, target, request)
	case RedisInfo:
		section, err := connectors.ParseInfo(input)
		if err != nil {
			return nil, err
		}
		return connectors.InfoRedis(ctx, target, section)
	case RedisSet:
		request, err := connectors.ParseSet(input)
		if err != nil {
			return nil, err
		}
		return connectors.SetRedis(ctx, target, request)
	case RedisExpire:
		request, err := connectors.ParseExpire(input)
		if err != nil {
			return nil, err
		}
		return connectors.ExpireRedis(ctx, target, request)
	case RedisDel:
		key, err := connectors.ParseKey(input)
		if err != nil {
			return nil, err
		}
		return connectors.DelRedis(ctx, target, key)
	case RedisApply:
		request, err := connectors.ParseApply(input)
		if err != nil {
			return nil, err
		}
		return connectors.ApplyRedis(ctx, target, request)
	case RedisCommand:
		request, err := connectors.ParseCommand(input)
		if err != nil {
			return nil, err
		}
		return connectors.CommandRedis(ctx, target, request)
	default:
		return nil, errors.New("operação fora do catálogo")
	}
}
