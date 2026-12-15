package connectors

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ValueRequest pede o valor de uma chave, uma página por vez.
type ValueRequest struct {
	Key    string
	Cursor string
	Count  int
}

// ParseValue lê `key`, `cursor` e `count` (até 500 itens).
func ParseValue(input map[string]any) (ValueRequest, error) {
	key, err := ParseKey(input)
	if err != nil {
		return ValueRequest{}, err
	}
	cursor, _ := input["cursor"].(string)
	if len(cursor) > 64 {
		cursor = ""
	}
	return ValueRequest{Key: key, Cursor: cursor, Count: clampCount(input["count"], DefaultItems, MaxItems)}, nil
}

// Item é um elemento de uma estrutura: campo e valor (hash), índice e valor
// (lista), membro (set), membro e score (zset), id e campos em JSON (stream).
type Item struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// ValueResult é o valor lido pelo tipo. `Cursor` vazio é o fim.
type ValueResult struct {
	Key         string  `json:"key"`
	Type        string  `json:"type"`
	TTL         int64   `json:"ttl"`
	Length      int64   `json:"length"`
	MemoryBytes *int64  `json:"memoryBytes"`
	String      *string `json:"string,omitempty"`
	Items       []Item  `json:"items"`
	Cursor      string  `json:"cursor"`
	ValuesCut   bool    `json:"valuesCut"`
	DurationMs  int64   `json:"durationMs"`
}

// GetRedis lê TYPE e TTL e depois o valor com o comando do tipo, sempre com
// limite: GETRANGE, HSCAN, LRANGE, SSCAN, ZRANGE e XRANGE com COUNT.
func GetRedis(ctx context.Context, t Target, req ValueRequest) (ValueResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (ValueResult, error) {
		started := time.Now()
		kind, err := client.Type(ctx, req.Key).Result()
		if err != nil {
			return ValueResult{}, err
		}
		out := ValueResult{Key: req.Key, Type: kind, TTL: -2, Items: []Item{}}
		if kind == "none" {
			out.DurationMs = time.Since(started).Milliseconds()
			return out, nil
		}
		ttl, err := client.TTL(ctx, req.Key).Result()
		if err != nil {
			return ValueResult{}, err
		}
		out.TTL = ttlSeconds(ttl)
		if memory, err := client.MemoryUsage(ctx, req.Key).Result(); err == nil {
			out.MemoryBytes = &memory
		}
		if err := readValue(ctx, client, req, &out); err != nil {
			return ValueResult{}, err
		}
		out.DurationMs = time.Since(started).Milliseconds()
		return out, nil
	})
}

func readValue(ctx context.Context, client *redis.Client, req ValueRequest, out *ValueResult) error {
	var err error
	switch out.Type {
	case "string":
		err = readString(ctx, client, req, out)
	case "hash":
		err = readHash(ctx, client, req, out)
	case "list":
		err = readList(ctx, client, req, out)
	case "set":
		err = readSet(ctx, client, req, out)
	case "zset":
		err = readZSet(ctx, client, req, out)
	case "stream":
		err = readStream(ctx, client, req, out)
	default:
		// Tipo de módulo (JSON, TimeSeries...): só tipo, TTL e memória.
	}
	return err
}

func (out *ValueResult) add(name, value string) {
	cut, clipped := clip(value, MaxItemBytes)
	out.ValuesCut = out.ValuesCut || clipped
	out.Items = append(out.Items, Item{Name: name, Value: cut})
}

func readString(ctx context.Context, client *redis.Client, _ ValueRequest, out *ValueResult) error {
	length, err := client.StrLen(ctx, out.Key).Result()
	if err != nil {
		return err
	}
	value, err := client.GetRange(ctx, out.Key, 0, MaxStringBytes-1).Result()
	if err != nil {
		return err
	}
	text, cut := clip(value, MaxStringBytes)
	out.Length, out.String, out.ValuesCut = length, &text, cut || length > MaxStringBytes
	return nil
}

func readHash(ctx context.Context, client *redis.Client, req ValueRequest, out *ValueResult) error {
	length, err := client.HLen(ctx, out.Key).Result()
	if err != nil {
		return err
	}
	out.Length = length
	cursor := cursorOf(req.Cursor)
	for round := 0; round < MaxScanRounds && len(out.Items) < req.Count; round++ {
		pairs, next, err := client.HScan(ctx, out.Key, cursor, "*", int64(req.Count)).Result()
		if err != nil {
			return err
		}
		for index := 0; index+1 < len(pairs); index += 2 {
			out.add(pairs[index], pairs[index+1])
		}
		if cursor = next; cursor == 0 {
			break
		}
	}
	out.Cursor = scanCursor(cursor)
	return nil
}

func readSet(ctx context.Context, client *redis.Client, req ValueRequest, out *ValueResult) error {
	length, err := client.SCard(ctx, out.Key).Result()
	if err != nil {
		return err
	}
	out.Length = length
	cursor := cursorOf(req.Cursor)
	for round := 0; round < MaxScanRounds && len(out.Items) < req.Count; round++ {
		members, next, err := client.SScan(ctx, out.Key, cursor, "*", int64(req.Count)).Result()
		if err != nil {
			return err
		}
		for _, member := range members {
			out.add(member, "")
		}
		if cursor = next; cursor == 0 {
			break
		}
	}
	out.Cursor = scanCursor(cursor)
	return nil
}

func readList(ctx context.Context, client *redis.Client, req ValueRequest, out *ValueResult) error {
	length, err := client.LLen(ctx, out.Key).Result()
	if err != nil {
		return err
	}
	out.Length = length
	start := offsetOf(req.Cursor)
	values, err := client.LRange(ctx, out.Key, start, start+int64(req.Count)-1).Result()
	if err != nil {
		return err
	}
	for index, value := range values {
		out.add(strconv.FormatInt(start+int64(index), 10), value)
	}
	out.Cursor = nextOffset(start, len(values), req.Count, length)
	return nil
}

func readZSet(ctx context.Context, client *redis.Client, req ValueRequest, out *ValueResult) error {
	length, err := client.ZCard(ctx, out.Key).Result()
	if err != nil {
		return err
	}
	out.Length = length
	start := offsetOf(req.Cursor)
	members, err := client.ZRangeWithScores(ctx, out.Key, start, start+int64(req.Count)-1).Result()
	if err != nil {
		return err
	}
	for _, member := range members {
		out.add(fmt.Sprint(member.Member), strconv.FormatFloat(member.Score, 'g', -1, 64))
	}
	out.Cursor = nextOffset(start, len(members), req.Count, length)
	return nil
}

// readStream lê em ordem de id; o cursor é o último id lido (exclusivo).
func readStream(ctx context.Context, client *redis.Client, req ValueRequest, out *ValueResult) error {
	length, err := client.XLen(ctx, out.Key).Result()
	if err != nil {
		return err
	}
	out.Length = length
	start := "-"
	if req.Cursor != "" {
		start = "(" + req.Cursor
	}
	messages, err := client.XRangeN(ctx, out.Key, start, "+", int64(req.Count)).Result()
	if err != nil {
		return err
	}
	for _, message := range messages {
		fields, _ := json.Marshal(sortedFields(message.Values))
		out.add(message.ID, string(fields))
	}
	if len(messages) == req.Count {
		out.Cursor = messages[len(messages)-1].ID
	}
	return nil
}

// sortedFields guarda a ordem dos campos para o JSON sair estável.
func sortedFields(values map[string]any) map[string]string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make(map[string]string, len(keys))
	for _, key := range keys {
		out[key] = fmt.Sprint(values[key])
	}
	return out
}

func scanCursor(cursor uint64) string {
	if cursor == 0 {
		return ""
	}
	return strconv.FormatUint(cursor, 10)
}

func offsetOf(cursor string) int64 {
	offset, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil || offset < 0 {
		return 0
	}
	return offset
}

func nextOffset(start int64, read, count int, length int64) string {
	next := start + int64(read)
	if read < count || next >= length {
		return ""
	}
	return strconv.FormatInt(next, 10)
}

// InfoResult é o INFO em campos por seção, mais o DBSIZE do banco.
type InfoResult struct {
	Sections   map[string]map[string]string `json:"sections"`
	DBSize     int64                        `json:"dbSize"`
	DurationMs int64                        `json:"durationMs"`
}

// ParseInfo aceita só seções da lista fechada.
func ParseInfo(input map[string]any) (string, error) {
	section, _ := input["section"].(string)
	section = strings.ToLower(strings.TrimSpace(section))
	if _, ok := InfoSections[section]; !ok {
		return "", ErrBadSection
	}
	return section, nil
}

// InfoRedis roda INFO (padrão ou uma seção) e DBSIZE.
func InfoRedis(ctx context.Context, t Target, section string) (InfoResult, error) {
	return withRedis(ctx, t, func(ctx context.Context, client *redis.Client) (InfoResult, error) {
		started := time.Now()
		var raw string
		var err error
		if section == "" {
			raw, err = client.Info(ctx).Result()
		} else {
			raw, err = client.Info(ctx, section).Result()
		}
		if err != nil {
			return InfoResult{}, err
		}
		size, err := client.DBSize(ctx).Result()
		if err != nil {
			return InfoResult{}, err
		}
		return InfoResult{Sections: parseInfo(raw), DBSize: size, DurationMs: time.Since(started).Milliseconds()}, nil
	})
}

func parseInfo(raw string) map[string]map[string]string {
	sections := map[string]map[string]string{}
	current := ""
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if name, ok := strings.CutPrefix(line, "# "); ok {
			current = strings.ToLower(name)
			sections[current] = map[string]string{}
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok || current == "" {
			continue
		}
		sections[current][key] = value
	}
	return sections
}
