package connectors

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestParseScanClampsAndDefaults(t *testing.T) {
	request, err := ParseScan(map[string]any{"cursor": "42", "count": float64(9999)})
	if err != nil || request.Match != "*" || request.Cursor != 42 || request.Count != MaxScanCount {
		t.Fatalf("pedido errado: %+v %v", request, err)
	}
	if request, _ := ParseScan(map[string]any{"cursor": "x"}); request.Cursor != 0 || request.Count != DefaultScanCount {
		t.Fatalf("padrão errado: %+v", request)
	}
	if _, err := ParseScan(map[string]any{"match": strings.Repeat("a", MaxPatternBytes+1)}); !errors.Is(err, ErrBadPattern) {
		t.Fatal("padrão longo aceito")
	}
}

func TestParseKeyAndWrites(t *testing.T) {
	for _, key := range []any{nil, "", strings.Repeat("k", MaxKeyBytes+1), 3} {
		if _, err := ParseKey(map[string]any{"key": key}); !errors.Is(err, ErrBadKey) {
			t.Fatalf("chave inválida aceita: %v", key)
		}
	}
	if _, err := ParseSet(map[string]any{"key": "k"}); !errors.Is(err, ErrBadValue) {
		t.Fatal("SET sem valor aceito")
	}
	if _, err := ParseSet(map[string]any{"key": "k", "value": strings.Repeat("v", MaxSetValue+1)}); !errors.Is(err, ErrBadValue) {
		t.Fatal("valor maior que 512 KB aceito")
	}
	if _, err := ParseSet(map[string]any{"key": "k", "value": "", "mode": "keepttl"}); !errors.Is(err, ErrBadMode) {
		t.Fatal("modo fora da lista aceito")
	}
	if _, err := ParseSet(map[string]any{"key": "k", "value": "v", "ttlSec": float64(-5)}); !errors.Is(err, ErrBadTTL) {
		t.Fatal("TTL negativo aceito")
	}
	request, err := ParseSet(map[string]any{"key": "k", "value": "v", "ttlSec": float64(60), "mode": "nx"})
	if err != nil || request.TTL != 60 || request.Mode != "nx" {
		t.Fatalf("SET errado: %+v %v", request, err)
	}
	if _, err := ParseExpire(map[string]any{"key": "k", "ttlSec": float64(MaxTTLSeconds + 1)}); !errors.Is(err, ErrBadTTL) {
		t.Fatal("TTL enorme aceito")
	}
}

func TestParseInfoOnlyKnownSections(t *testing.T) {
	if section, err := ParseInfo(map[string]any{"section": " Memory "}); err != nil || section != "memory" {
		t.Fatalf("seção errada: %q %v", section, err)
	}
	for _, section := range []string{"all", "everything", "commandstats", "config"} {
		if _, err := ParseInfo(map[string]any{"section": section}); !errors.Is(err, ErrBadSection) {
			t.Fatalf("seção fora da lista aceita: %q", section)
		}
	}
}

func TestParseInfoText(t *testing.T) {
	sections := parseInfo("# Server\r\nredis_version:7.4.1\r\n\r\n# Stats\r\nkeyspace_hits:10\r\n")
	if sections["server"]["redis_version"] != "7.4.1" || sections["stats"]["keyspace_hits"] != "10" {
		t.Fatalf("INFO lido errado: %v", sections)
	}
}

func TestOffsets(t *testing.T) {
	if nextOffset(0, 100, 100, 250) != "100" || nextOffset(200, 50, 100, 250) != "" || nextOffset(100, 100, 100, 200) != "" {
		t.Fatal("paginação por índice errada")
	}
	if offsetOf("-3") != 0 || offsetOf("x") != 0 || offsetOf("7") != 7 {
		t.Fatal("offset inválido aceito")
	}
}

// redisTarget lê CONNECTOR_TEST_REDIS=host:port[:user:senha[:db]]. Sem ela, pula.
func redisTarget(t *testing.T) Target {
	t.Helper()
	raw := os.Getenv("CONNECTOR_TEST_REDIS")
	if raw == "" {
		t.Skip("CONNECTOR_TEST_REDIS não definido")
	}
	parts := strings.SplitN(raw, ":", 5)
	if len(parts) < 2 {
		t.Fatal("CONNECTOR_TEST_REDIS=host:port[:user:senha[:db]]")
	}
	port, _ := strconv.Atoi(parts[1])
	target := Target{Kind: "redis", Host: parts[0], Port: port, Database: "15"}
	if len(parts) >= 4 {
		target.Username, target.Secret = parts[2], parts[3]
	}
	if len(parts) == 5 {
		target.Database = parts[4]
	}
	return target
}

// seedRedis grava um exemplo de cada tipo no banco de teste e limpa no fim.
func seedRedis(t *testing.T, target Target) {
	t.Helper()
	ctx := context.Background()
	client, err := redisClient(target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.FlushDB(context.Background()); client.Close() })
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	pipe := client.Pipeline()
	for index := 0; index < 3000; index++ {
		pipe.Set(ctx, fmt.Sprintf("probe:many:%d", index), index, 0)
	}
	pipe.Set(ctx, "probe:string", `{"ok":true}`, 0)
	pipe.Expire(ctx, "probe:string", 3600e9)
	pipe.Set(ctx, "probe:big", strings.Repeat("x", MaxStringBytes+10), 0)
	for index := 0; index < 250; index++ {
		pipe.HSet(ctx, "probe:hash", fmt.Sprintf("f%d", index), index)
		pipe.RPush(ctx, "probe:list", fmt.Sprintf("item-%d", index))
		pipe.SAdd(ctx, "probe:set", fmt.Sprintf("m%d", index))
		pipe.ZAdd(ctx, "probe:zset", redis.Z{Score: float64(index), Member: fmt.Sprintf("z%d", index)})
	}
	for index := 0; index < 5; index++ {
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: "probe:stream", Values: map[string]any{"n": index}})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRedisScanPagesWithoutKeys(t *testing.T) {
	target := redisTarget(t)
	seedRedis(t, target)
	ctx := context.Background()
	seen := map[string]bool{}
	cursor := "0"
	pages := 0
	for {
		request, _ := ParseScan(map[string]any{"match": "probe:many:*", "cursor": cursor, "count": float64(500)})
		page, err := ScanRedis(ctx, target, request)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Keys) > 2*MaxScanCount {
			t.Fatalf("página com %d chaves", len(page.Keys))
		}
		for _, key := range page.Keys {
			if key.Type != "string" || key.TTL != -1 {
				t.Fatalf("chave errada: %+v", key)
			}
			seen[key.Key] = true
		}
		pages++
		if cursor = page.Cursor; cursor == "0" {
			break
		}
		if pages > 100 {
			t.Fatal("SCAN não terminou")
		}
	}
	if len(seen) != 3000 || pages < 2 {
		t.Fatalf("varredura incompleta: %d chaves em %d páginas", len(seen), pages)
	}
}

func TestRedisGetReadsEveryType(t *testing.T) {
	target := redisTarget(t)
	seedRedis(t, target)
	ctx := context.Background()
	get := func(key, cursor string) ValueResult {
		t.Helper()
		result, err := GetRedis(ctx, target, ValueRequest{Key: key, Cursor: cursor, Count: 100})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	text := get("probe:string", "")
	if text.Type != "string" || *text.String != `{"ok":true}` || text.TTL <= 0 || text.ValuesCut {
		t.Fatalf("string errada: %+v", text)
	}
	if big := get("probe:big", ""); !big.ValuesCut || len(*big.String) != MaxStringBytes || big.Length != MaxStringBytes+10 {
		t.Fatalf("string grande não foi cortada: %d", len(*big.String))
	}
	if missing := get("probe:nada", ""); missing.Type != "none" || missing.TTL != -2 {
		t.Fatalf("chave ausente errada: %+v", missing)
	}

	for _, key := range []string{"probe:hash", "probe:list", "probe:set", "probe:zset"} {
		all := map[string]bool{}
		cursor := ""
		for page := 0; page < 20; page++ {
			result := get(key, cursor)
			if result.Length != 250 {
				t.Fatalf("%s: tamanho %d", key, result.Length)
			}
			for _, item := range result.Items {
				all[item.Name] = true
			}
			if cursor = result.Cursor; cursor == "" {
				break
			}
		}
		if len(all) != 250 {
			t.Fatalf("%s: %d itens", key, len(all))
		}
	}
	if list := get("probe:list", ""); list.Items[0].Name != "0" || list.Items[0].Value != "item-0" || list.Cursor != "100" {
		t.Fatalf("lista errada: %+v", list.Items[0])
	}
	if zset := get("probe:zset", "100"); zset.Items[0].Name != "z100" || zset.Items[0].Value != "100" {
		t.Fatalf("zset errado: %+v", zset.Items[0])
	}
	stream := get("probe:stream", "")
	if stream.Length != 5 || len(stream.Items) != 5 || stream.Items[0].Value != `{"n":"0"}` || stream.Cursor != "" {
		t.Fatalf("stream errado: %+v", stream)
	}
}

func TestRedisInfo(t *testing.T) {
	target := redisTarget(t)
	seedRedis(t, target)
	result, err := InfoRedis(context.Background(), target, "")
	if err != nil {
		t.Fatal(err)
	}
	if result.DBSize < 3000 || result.Sections["server"]["redis_version"] == "" || result.Sections["stats"] == nil {
		t.Fatalf("INFO errado: dbsize=%d", result.DBSize)
	}
	memory, err := InfoRedis(context.Background(), target, "memory")
	if err != nil || memory.Sections["memory"]["used_memory"] == "" || memory.Sections["server"] != nil {
		t.Fatalf("INFO memory errado: %v", err)
	}
}

func TestRedisWrites(t *testing.T) {
	target := redisTarget(t)
	seedRedis(t, target)
	ctx := context.Background()

	set, err := SetRedis(ctx, target, SetRequest{Key: "probe:new", Value: "novo", TTL: 120})
	if err != nil || !set.Applied {
		t.Fatalf("SET falhou: %+v %v", set, err)
	}
	if value, _ := GetRedis(ctx, target, ValueRequest{Key: "probe:new", Count: 1}); *value.String != "novo" || value.TTL <= 0 || value.TTL > 120 {
		t.Fatalf("SET gravou errado: %+v", value)
	}
	if nx, _ := SetRedis(ctx, target, SetRequest{Key: "probe:new", Value: "outro", Mode: "nx"}); nx.Applied {
		t.Fatal("SET NX sobrescreveu")
	}
	if xx, _ := SetRedis(ctx, target, SetRequest{Key: "probe:ausente", Value: "x", Mode: "xx"}); xx.Applied {
		t.Fatal("SET XX criou chave")
	}

	if persist, err := ExpireRedis(ctx, target, ExpireRequest{Key: "probe:new"}); err != nil || !persist.Applied {
		t.Fatalf("PERSIST falhou: %+v %v", persist, err)
	}
	if value, _ := GetRedis(ctx, target, ValueRequest{Key: "probe:new", Count: 1}); value.TTL != -1 {
		t.Fatalf("PERSIST não tirou o TTL: %d", value.TTL)
	}
	if expire, _ := ExpireRedis(ctx, target, ExpireRequest{Key: "probe:new", TTL: 30}); !expire.Applied {
		t.Fatal("EXPIRE falhou")
	}

	// DEL de padrão apaga só a chave com esse nome literal, que não existe.
	if pattern, _ := DelRedis(ctx, target, "probe:many:*"); pattern.Applied {
		t.Fatal("DEL tratou o nome como padrão")
	}
	if size, _ := InfoRedis(ctx, target, "keyspace"); size.DBSize < 3000 {
		t.Fatalf("chaves sumiram: %d", size.DBSize)
	}
	if deleted, _ := DelRedis(ctx, target, "probe:new"); !deleted.Applied {
		t.Fatal("DEL não apagou")
	}
}

func TestRedisErrorIsScrubbed(t *testing.T) {
	target := redisTarget(t)
	target.Username, target.Secret = "fantasma", "senha-que-nao-existe"
	_, err := GetRedis(context.Background(), target, ValueRequest{Key: "x", Count: 1})
	if err == nil {
		t.Skip("Redis sem autenticação aceita qualquer usuário")
	}
	message := Scrub(err, target)
	if strings.Contains(message, "senha-que-nao-existe") || strings.Contains(message, "fantasma") {
		t.Fatalf("erro com segredo: %s", message)
	}
}
