package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Tetos do comando livre do console: argumentos, itens da resposta e texto
// de cada item.
const (
	MaxCommandArgs  = 64
	MaxCommandBytes = 1 << 20
	MaxReplyItems   = 1000
	MaxReplyText    = 4096
)

var (
	ErrCommandDenied = errors.New("comando fora da lista do console")
	ErrCommandWrite  = errors.New("comando de escrita pede o modo escrita")
	ErrBadCommand    = errors.New("comando vazio ou grande demais")
)

// redisReadCommands e redisWriteCommands são a lista fechada do "Novo
// comando". Fora delas: KEYS, FLUSH*, CONFIG, EVAL/SCRIPT/FUNCTION, ACL,
// CLIENT, DEBUG, SHUTDOWN, MIGRATE, MONITOR, SELECT, SUBSCRIBE, bloqueantes...
var redisReadCommands = setOf("get", "mget", "strlen", "getrange", "exists", "type", "ttl", "pttl",
	"expiretime", "hget", "hmget", "hgetall", "hkeys", "hvals", "hlen", "hexists", "hstrlen", "hscan",
	"lrange", "llen", "lindex", "lpos", "smembers", "scard", "sismember", "smismember", "srandmember",
	"sscan", "zrange", "zrevrange", "zrangebyscore", "zrevrangebyscore", "zscore", "zmscore", "zcard",
	"zcount", "zrank", "zrevrank", "zscan", "scan", "dbsize", "info", "memory", "object", "xlen",
	"xrange", "xrevrange", "ping", "echo", "time", "getbit", "bitcount", "pfcount")

var redisWriteCommands = setOf("set", "setex", "psetex", "setnx", "getdel", "append", "incr", "incrby",
	"incrbyfloat", "decr", "decrby", "del", "unlink", "expire", "pexpire", "expireat", "persist", "rename",
	"renamenx", "copy", "hset", "hsetnx", "hdel", "hincrby", "hincrbyfloat", "lpush", "rpush", "lpop",
	"rpop", "lset", "lrem", "ltrim", "linsert", "sadd", "srem", "spop", "smove", "zadd", "zrem",
	"zincrby", "zremrangebyscore", "zremrangebyrank", "xadd", "xdel", "setbit", "pfadd")

// Subcomandos aceitos onde o comando tem outros perigosos.
var redisSubcommands = map[string]map[string]struct{}{
	"memory": setOf("usage"),
	"object": setOf("encoding", "idletime", "freq", "refcount"),
}

func setOf(names ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(names))
	for _, name := range names {
		out[name] = struct{}{}
	}
	return out
}

// CommandRequest é um comando do console: argumentos já separados pela API.
type CommandRequest struct {
	Args  []string
	Write bool
}

// CommandResult é a resposta: escalar em Value ou lista em Items.
type CommandResult struct {
	Kind       string   `json:"kind"`
	Value      *string  `json:"value,omitempty"`
	Items      []string `json:"items,omitempty"`
	Truncated  bool     `json:"truncated"`
	DurationMs int64    `json:"durationMs"`
}

// ParseCommand lê `args` e `write`, e confere a lista fechada.
func ParseCommand(input map[string]any) (CommandRequest, error) {
	raw, ok := input["args"].([]any)
	if !ok || len(raw) == 0 || len(raw) > MaxCommandArgs {
		return CommandRequest{}, ErrBadCommand
	}
	args := make([]string, 0, len(raw))
	size := 0
	for _, item := range raw {
		arg, ok := item.(string)
		if !ok {
			return CommandRequest{}, ErrBadCommand
		}
		size += len(arg)
		args = append(args, arg)
	}
	if size > MaxCommandBytes {
		return CommandRequest{}, ErrBadCommand
	}
	write, _ := input["write"].(bool)
	request := CommandRequest{Args: args, Write: write}
	return request, CheckCommand(request)
}

// CheckCommand recusa o que não está na lista ou escrita sem o modo escrita.
func CheckCommand(request CommandRequest) error {
	name := strings.ToLower(request.Args[0])
	if subs, ok := redisSubcommands[name]; ok {
		if len(request.Args) < 2 {
			return ErrCommandDenied
		}
		if _, ok := subs[strings.ToLower(request.Args[1])]; !ok {
			return ErrCommandDenied
		}
	}
	if _, ok := redisReadCommands[name]; ok {
		return nil
	}
	if _, ok := redisWriteCommands[name]; ok {
		if !request.Write {
			return ErrCommandWrite
		}
		return nil
	}
	return ErrCommandDenied
}

// CommandRedis roda um comando da lista e formata a resposta como texto.
func CommandRedis(ctx context.Context, t Target, request CommandRequest) (CommandResult, error) {
	if err := CheckCommand(request); err != nil {
		return CommandResult{}, err
	}
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (CommandResult, error) {
		args := make([]any, len(request.Args))
		for i, arg := range request.Args {
			args[i] = arg
		}
		started := time.Now()
		reply, err := client.Do(ctx, args...).Result()
		if errors.Is(err, redis.Nil) {
			return CommandResult{Kind: "nil", DurationMs: time.Since(started).Milliseconds()}, nil
		}
		if err != nil {
			return CommandResult{}, err
		}
		result := formatReply(reply)
		result.DurationMs = time.Since(started).Milliseconds()
		return result, nil
	})
}

func formatReply(reply any) CommandResult {
	switch typed := reply.(type) {
	case []any:
		items, cut := listItems(typed)
		return CommandResult{Kind: "array", Items: items, Truncated: cut}
	case map[any]any:
		keys := make([]string, 0, len(typed))
		values := make(map[string]any, len(typed))
		for key, value := range typed {
			name := replyText(key)
			keys = append(keys, name)
			values[name] = value
		}
		sort.Strings(keys)
		items := make([]string, 0, 2*len(keys))
		for _, key := range keys {
			items = append(items, key, replyText(values[key]))
		}
		cut := len(items) > MaxReplyItems
		if cut {
			items = items[:MaxReplyItems]
		}
		return CommandResult{Kind: "map", Items: items, Truncated: cut}
	case nil:
		return CommandResult{Kind: "nil"}
	case int64:
		value := strconv.FormatInt(typed, 10)
		return CommandResult{Kind: "integer", Value: &value}
	default:
		value, cut := clip(replyText(typed), MaxReplyText)
		return CommandResult{Kind: "string", Value: &value, Truncated: cut}
	}
}

func listItems(list []any) ([]string, bool) {
	cut := len(list) > MaxReplyItems
	if cut {
		list = list[:MaxReplyItems]
	}
	items := make([]string, len(list))
	for i, item := range list {
		items[i] = replyText(item)
	}
	return items, cut
}

// replyText vira texto: aninhado sai em JSON, nil como (nil).
func replyText(value any) string {
	var text string
	switch typed := value.(type) {
	case nil:
		text = "(nil)"
	case string:
		text = typed
	case []any, map[any]any:
		encoded, err := json.Marshal(jsonable(typed))
		if err != nil {
			text = fmt.Sprint(typed)
		} else {
			text = string(encoded)
		}
	default:
		text = fmt.Sprint(typed)
	}
	clipped, _ := clip(text, MaxReplyText)
	return clipped
}

// jsonable troca map[any]any por map[string]any para o JSON.
func jsonable(value any) any {
	switch typed := value.(type) {
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = jsonable(item)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[fmt.Sprint(key)] = jsonable(item)
		}
		return out
	default:
		return typed
	}
}
