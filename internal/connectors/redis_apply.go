package connectors

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

// MaxApplyChanges limita as mudanças de um commit numa chave.
const MaxApplyChanges = 200

// ErrBadChange é a mudança fora da lista fechada ou sem os campos dela.
var ErrBadChange = errors.New("mudança inválida")

// ApplyChange é uma mudança salva no console. `Op` é fechado: hset, hdel,
// lset, sadd, srem, zadd, zrem, set ou expire (ttlSec 0 = PERSIST).
type ApplyChange struct {
	Op    string
	Field string
	Value string
	Index int64
	Score float64
	TTL   int
}

// ApplyRequest é o commit de uma chave: todas as mudanças num MULTI/EXEC.
type ApplyRequest struct {
	Key     string
	Changes []ApplyChange
}

// ApplyResult conta os comandos rodados. Nunca devolve valor.
type ApplyResult struct {
	Commands   int   `json:"commands"`
	DurationMs int64 `json:"durationMs"`
}

var needsValue = map[string]bool{"hset": true, "lset": true, "sadd": true, "srem": true, "zadd": true, "zrem": true, "set": true}

// ParseApply lê `key` e `changes`. Campo até 1 KB, valor até 512 KB.
func ParseApply(input map[string]any) (ApplyRequest, error) {
	key, err := ParseKey(input)
	if err != nil {
		return ApplyRequest{}, err
	}
	raw, ok := input["changes"].([]any)
	if !ok || len(raw) == 0 || len(raw) > MaxApplyChanges {
		return ApplyRequest{}, ErrBadChange
	}
	changes := make([]ApplyChange, 0, len(raw))
	for _, item := range raw {
		change, err := parseChange(item)
		if err != nil {
			return ApplyRequest{}, err
		}
		changes = append(changes, change)
	}
	return ApplyRequest{Key: key, Changes: changes}, nil
}

func parseChange(item any) (ApplyChange, error) {
	fields, ok := item.(map[string]any)
	if !ok {
		return ApplyChange{}, ErrBadChange
	}
	op, _ := fields["op"].(string)
	change := ApplyChange{Op: op}
	change.Field, _ = fields["field"].(string)
	if len(change.Field) > MaxKeyBytes {
		return ApplyChange{}, ErrBadChange
	}
	if needsValue[op] {
		value, ok := fields["value"].(string)
		if !ok || len(value) > MaxSetValue {
			return ApplyChange{}, ErrBadValue
		}
		change.Value = value
	}
	switch op {
	case "hset", "hdel":
		if change.Field == "" {
			return ApplyChange{}, ErrBadChange
		}
	case "lset":
		index, ok := fields["index"].(float64)
		if !ok || index != math.Trunc(index) {
			return ApplyChange{}, ErrBadChange
		}
		change.Index = int64(index)
	case "zadd":
		score, ok := fields["score"].(float64)
		if !ok || math.IsNaN(score) || math.IsInf(score, 0) {
			return ApplyChange{}, ErrBadChange
		}
		change.Score = score
	case "expire":
		change.TTL = intOf(fields["ttlSec"])
		if change.TTL < 0 || change.TTL > MaxTTLSeconds {
			return ApplyChange{}, ErrBadTTL
		}
	case "sadd", "srem", "zrem", "set":
	default:
		return ApplyChange{}, ErrBadChange
	}
	return change, nil
}

// ErrKeyChanged é a chave que mudou de tipo entre o WATCH e o EXEC.
var ErrKeyChanged = errors.New("a chave mudou de tipo; recarregue antes do commit")

// opType diz o tipo de chave que cada mudança pede ("" serve para qualquer um).
var opType = map[string]string{
	"hset": "hash", "hdel": "hash", "lset": "list", "sadd": "set", "srem": "set",
	"zadd": "zset", "zrem": "zset", "set": "string", "expire": "",
}

// ApplyRedis roda as mudanças num MULTI/EXEC sob WATCH. Antes confere o tipo
// da chave, para um erro de tipo não deixar metade gravada. Comandos são
// tipados, nunca texto.
func ApplyRedis(ctx context.Context, t Target, req ApplyRequest) (ApplyResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (ApplyResult, error) {
		started := time.Now()
		err := client.Watch(ctx, func(tx *redis.Tx) error {
			kind, err := tx.Type(ctx, req.Key).Result()
			if err != nil {
				return err
			}
			for _, change := range req.Changes {
				if want := opType[change.Op]; want != "" && kind != "none" && kind != want {
					return ErrKeyChanged
				}
			}
			_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				for _, change := range req.Changes {
					queue(ctx, pipe, req.Key, change)
				}
				return nil
			})
			return err
		}, req.Key)
		if errors.Is(err, redis.TxFailedErr) {
			return ApplyResult{}, ErrKeyChanged
		}
		if err != nil {
			return ApplyResult{}, err
		}
		return ApplyResult{Commands: len(req.Changes), DurationMs: time.Since(started).Milliseconds()}, nil
	})
}

func queue(ctx context.Context, pipe redis.Pipeliner, key string, change ApplyChange) {
	switch change.Op {
	case "hset":
		pipe.HSet(ctx, key, change.Field, change.Value)
	case "hdel":
		pipe.HDel(ctx, key, change.Field)
	case "lset":
		pipe.LSet(ctx, key, change.Index, change.Value)
	case "sadd":
		pipe.SAdd(ctx, key, change.Value)
	case "srem":
		pipe.SRem(ctx, key, change.Value)
	case "zadd":
		pipe.ZAdd(ctx, key, redis.Z{Score: change.Score, Member: change.Value})
	case "zrem":
		pipe.ZRem(ctx, key, change.Value)
	case "set":
		pipe.SetArgs(ctx, key, change.Value, redis.SetArgs{KeepTTL: true})
	case "expire":
		if change.TTL == 0 {
			pipe.Persist(ctx, key)
		} else {
			pipe.Expire(ctx, key, time.Duration(change.TTL)*time.Second)
		}
	}
}
