package connectors

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Limites da leitura de tópico (plano 14).
const (
	// MaxKafkaValueBytes é o teto de chave e valor de uma mensagem.
	MaxKafkaValueBytes  = 64 << 10
	MaxKafkaHeaderBytes = 4 << 10
	MaxKafkaHeaders     = 64
	// kafkaIdle encerra a leitura quando o broker não manda nada por este
	// tempo: o fim capturado pode não ser alcançável (marcador de transação).
	kafkaIdle = 2 * time.Second
)

// Pontos de partida da leitura.
const (
	KafkaFromLatest    = "latest"    // últimas N
	KafkaFromEarliest  = "earliest"  // começo
	KafkaFromOffset    = "offset"    // a partir de um offset
	KafkaFromTimestamp = "timestamp" // a partir de um instante (ms)
)

var ErrKafkaBadConsume = errors.New("leitura de tópico inválida")

// KafkaConsumeRequest é a leitura estruturada que a API pede. Partition -1 é
// todas as partições.
type KafkaConsumeRequest struct {
	Topic     string
	Partition int32
	From      string
	Offset    int64
	Timestamp int64
	Count     int
	Limit     int
}

// ParseKafkaConsume lê o pedido da API.
func ParseKafkaConsume(input map[string]any) (KafkaConsumeRequest, error) {
	request := KafkaConsumeRequest{
		Topic:     stringOf(input["topic"]),
		Partition: -1,
		From:      stringOf(input["from"]),
		Offset:    int64Of(input["offset"]),
		Timestamp: int64Of(input["timestamp"]),
		Count:     intOf(input["count"]),
		Limit:     intOf(input["limit"]),
	}
	if err := kafkaTopicName(request.Topic); err != nil {
		return KafkaConsumeRequest{}, err
	}
	if value, ok := input["partition"]; ok && value != nil {
		partition := intOf(value)
		if partition < 0 || partition > 1<<20 {
			return KafkaConsumeRequest{}, fmt.Errorf("%w: partição", ErrKafkaBadConsume)
		}
		request.Partition = int32(partition)
	}
	if request.Limit < 1 {
		request.Limit = DefaultQueryRows
	}
	if request.Limit > MaxQueryRows {
		request.Limit = MaxQueryRows
	}
	switch request.From {
	case KafkaFromLatest:
		if request.Count < 1 || request.Count > request.Limit {
			request.Count = request.Limit
		}
	case KafkaFromEarliest:
	case KafkaFromOffset:
		if request.Offset < 0 {
			return KafkaConsumeRequest{}, fmt.Errorf("%w: offset", ErrKafkaBadConsume)
		}
	case KafkaFromTimestamp:
		if request.Timestamp < 0 {
			return KafkaConsumeRequest{}, fmt.Errorf("%w: timestamp", ErrKafkaBadConsume)
		}
	default:
		return KafkaConsumeRequest{}, fmt.Errorf("%w: início", ErrKafkaBadConsume)
	}
	return request, nil
}

// KafkaHeader é um header da mensagem.
type KafkaHeader struct {
	Key      string `json:"key"`
	Value    string `json:"value"`
	Encoding string `json:"encoding"`
}

// KafkaMessage é uma mensagem lida. Chave e valor vêm como texto se forem
// UTF-8 válido, senão em base64; acima de 64 KB são cortados.
type KafkaMessage struct {
	Partition     int32         `json:"partition"`
	Offset        int64         `json:"offset"`
	Timestamp     int64         `json:"timestamp"`
	Key           *string       `json:"key"`
	KeyEncoding   string        `json:"keyEncoding"`
	KeySize       int           `json:"keySize"`
	Value         *string       `json:"value"`
	ValueEncoding string        `json:"valueEncoding"`
	ValueSize     int           `json:"valueSize"`
	Cut           bool          `json:"cut"`
	Headers       []KafkaHeader `json:"headers"`
	size          int
}

type KafkaPartitionRange struct {
	Partition int32 `json:"partition"`
	From      int64 `json:"from"`
	End       int64 `json:"end"`
}

type KafkaConsumeResult struct {
	Topic      string                `json:"topic"`
	Messages   []KafkaMessage        `json:"messages"`
	Ranges     []KafkaPartitionRange `json:"ranges"`
	RowCount   int                   `json:"rowCount"`
	Truncated  bool                  `json:"truncated"`
	CellsCut   bool                  `json:"cellsCut"`
	TimedOut   bool                  `json:"timedOut"`
	DurationMs int64                 `json:"durationMs"`
}

// ConsumeKafka lê mensagens de um tópico sem grupo de consumo: as partições
// são atribuídas direto ao cliente (sem group id), então nenhum offset é
// gravado e nenhum consumidor real é afetado. Para no limite, no teto de
// bytes, no fim capturado de cada partição ou em 15 s, o que vier antes.
func ConsumeKafka(ctx context.Context, t Target, req KafkaConsumeRequest) (KafkaConsumeResult, error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout+ConnectTimeout)
	defer cancel()
	admin, err := connectKafka(t)
	if err != nil {
		return KafkaConsumeResult{}, err
	}
	ranges, err := kafkaRanges(ctx, kadm.NewClient(admin), req)
	admin.Close()
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return KafkaConsumeResult{}, context.Canceled
		}
		return KafkaConsumeResult{}, err
	}
	out := KafkaConsumeResult{Topic: req.Topic, Messages: []KafkaMessage{}, Ranges: ranges}
	assign := map[int32]kgo.Offset{}
	pending := map[int32]int64{}
	for _, r := range ranges {
		if r.From < r.End {
			assign[r.Partition] = kgo.NewOffset().At(r.From)
			pending[r.Partition] = r.End
		}
	}
	if len(assign) > 0 {
		if err := readKafka(ctx, t, req, assign, pending, &out); err != nil {
			return KafkaConsumeResult{}, err
		}
	}
	finishKafka(req, &out)
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

// kafkaRanges captura, por partição, de onde ler e o fim (high watermark) no
// momento do pedido. Mensagem que chegar depois não entra.
func kafkaRanges(ctx context.Context, admin *kadm.Client, req KafkaConsumeRequest) ([]KafkaPartitionRange, error) {
	starts, err := admin.ListStartOffsets(ctx, req.Topic)
	if err != nil {
		return nil, err
	}
	ends, err := admin.ListEndOffsets(ctx, req.Topic)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		return nil, err
	}
	var after kadm.ListedOffsets
	if req.From == KafkaFromTimestamp {
		if after, err = admin.ListOffsetsAfterMilli(ctx, req.Timestamp, req.Topic); err != nil {
			return nil, err
		}
	}
	partitions := ends[req.Topic]
	if req.Partition >= 0 {
		if _, ok := partitions[req.Partition]; !ok {
			return nil, fmt.Errorf("%w: a partição %d não existe no tópico", ErrKafkaBadConsume, req.Partition)
		}
	}
	ranges := []KafkaPartitionRange{}
	for _, id := range sortedPartitions(partitions) {
		if req.Partition >= 0 && id != req.Partition {
			continue
		}
		end := partitions[id].Offset
		first := int64(0)
		if start, ok := starts.Lookup(req.Topic, id); ok && start.Offset > 0 {
			first = start.Offset
		}
		from := first
		switch req.From {
		case KafkaFromLatest:
			from = end - int64(req.Count)
		case KafkaFromOffset:
			from = req.Offset
		case KafkaFromTimestamp:
			from = end
			if found, ok := after.Lookup(req.Topic, id); ok && found.Err == nil && found.Offset >= 0 {
				from = found.Offset
			}
		}
		from = max(min(from, end), first)
		ranges = append(ranges, KafkaPartitionRange{Partition: id, From: from, End: end})
	}
	return ranges, nil
}

func readKafka(ctx context.Context, t Target, req KafkaConsumeRequest, assign map[int32]kgo.Offset, pending map[int32]int64, out *KafkaConsumeResult) error {
	client, err := connectKafka(t,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{req.Topic: assign}),
		kgo.FetchMaxBytes(4<<20),
		kgo.FetchMaxPartitionBytes(1<<20),
		kgo.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	reading, stop := context.WithTimeout(ctx, CommandTimeout)
	defer stop()
	size := 0
	latest := req.From == KafkaFromLatest
	for len(pending) > 0 {
		idle, cancelIdle := context.WithTimeout(reading, kafkaIdle)
		fetches := client.PollFetches(idle)
		cancelIdle()
		if errors.Is(ctx.Err(), context.Canceled) {
			return context.Canceled
		}
		if reading.Err() != nil {
			out.TimedOut = true
			break
		}
		var fatal error
		fetches.EachError(func(_ string, _ int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && fatal == nil {
				fatal = err
			}
		})
		if fatal != nil {
			return fatal
		}
		got := 0
		full := false
		fetches.EachRecord(func(record *kgo.Record) {
			end, open := pending[record.Partition]
			if !open || record.Offset >= end || full {
				return
			}
			got++
			if record.Offset >= end-1 {
				delete(pending, record.Partition)
			}
			message := kafkaMessage(record)
			out.CellsCut = out.CellsCut || message.Cut
			out.Messages = append(out.Messages, message)
			size += message.size
			if !latest && (len(out.Messages) >= req.Limit || size > MaxResultBytes) {
				full = true
			}
		})
		if latest {
			size = trimLatest(out, req.Count)
		}
		if full {
			break
		}
		if got == 0 {
			break // nada novo em 2 s: o resto não é alcançável
		}
	}
	// Sobrou partição por ler: há mais mensagens que as devolvidas.
	if !latest && len(pending) > 0 && len(out.Messages) >= req.Limit {
		out.Truncated = true
	}
	if !latest && size > MaxResultBytes {
		out.Truncated = true
	}
	return nil
}

// trimLatest guarda só as N mais novas (por instante, depois partição e
// offset) e dentro do teto de bytes. Devolve o tamanho que sobrou.
func trimLatest(out *KafkaConsumeResult, count int) int {
	sortKafka(out.Messages)
	if len(out.Messages) > count {
		out.Messages = out.Messages[len(out.Messages)-count:]
	}
	size := 0
	keep := 0
	for i := len(out.Messages) - 1; i >= 0; i-- {
		if size+out.Messages[i].size > MaxResultBytes && keep > 0 {
			out.Messages = out.Messages[i+1:]
			out.Truncated = true
			return size
		}
		size += out.Messages[i].size
		keep++
	}
	return size
}

func finishKafka(req KafkaConsumeRequest, out *KafkaConsumeResult) {
	sortKafka(out.Messages)
	if len(out.Messages) > req.Limit {
		out.Messages = out.Messages[:req.Limit]
		out.Truncated = true
	}
	out.RowCount = len(out.Messages)
}

func sortKafka(messages []KafkaMessage) {
	sort.SliceStable(messages, func(i, j int) bool {
		a, b := messages[i], messages[j]
		if a.Timestamp != b.Timestamp {
			return a.Timestamp < b.Timestamp
		}
		if a.Partition != b.Partition {
			return a.Partition < b.Partition
		}
		return a.Offset < b.Offset
	})
}

func kafkaMessage(record *kgo.Record) KafkaMessage {
	message := KafkaMessage{
		Partition: record.Partition,
		Offset:    record.Offset,
		Timestamp: record.Timestamp.UnixMilli(),
		KeySize:   len(record.Key),
		ValueSize: len(record.Value),
		Headers:   []KafkaHeader{},
	}
	var cut bool
	if record.Key != nil {
		key, encoding, keyCut := kafkaBytes(record.Key, MaxKafkaValueBytes)
		message.Key, message.KeyEncoding, cut = &key, encoding, keyCut
		message.size += len(key)
	}
	if record.Value != nil {
		value, encoding, valueCut := kafkaBytes(record.Value, MaxKafkaValueBytes)
		message.Value, message.ValueEncoding = &value, encoding
		cut = cut || valueCut
		message.size += len(value)
	}
	for i, header := range record.Headers {
		if i >= MaxKafkaHeaders {
			cut = true
			break
		}
		value, encoding, headerCut := kafkaBytes(header.Value, MaxKafkaHeaderBytes)
		key := header.Key
		if len(key) > 256 {
			key = key[:256]
		}
		cut = cut || headerCut
		message.Headers = append(message.Headers, KafkaHeader{Key: key, Value: value, Encoding: encoding})
		message.size += len(key) + len(value)
	}
	message.Cut = cut
	return message
}

// kafkaBytes devolve texto se for UTF-8 válido, senão base64. Corta antes em
// `limit` bytes (no texto, sem partir um caractere).
func kafkaBytes(raw []byte, limit int) (string, string, bool) {
	cut := false
	if len(raw) > limit {
		raw = raw[:limit]
		cut = true
		if utf8.Valid(raw[:limit-utf8.UTFMax]) {
			for len(raw) > 0 && !utf8.Valid(raw) {
				raw = raw[:len(raw)-1]
			}
		}
	}
	if utf8.Valid(raw) {
		return string(raw), "text", cut
	}
	return base64.StdEncoding.EncodeToString(raw), "base64", cut
}

func int64Of(value any) int64 {
	switch number := value.(type) {
	case float64:
		return int64(number)
	case int64:
		return number
	case int:
		return int64(number)
	default:
		return 0
	}
}
