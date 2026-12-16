package connectors

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaSeeds(t *testing.T) {
	target := Target{Kind: "kafka", Host: "b1, b2:9093,10.0.0.3:19092 , [fd00::1]:9094", Port: 9092}
	seeds, err := target.KafkaSeeds()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"b1:9092", "b2:9093", "10.0.0.3:19092", "[fd00::1]:9094"}
	if strings.Join(seeds, " ") != strings.Join(want, " ") {
		t.Fatalf("seeds: %v", seeds)
	}
	for _, bad := range []string{"", " , ", "b1:0", "b1:99999", "user@b1:9092", "b1/x:9092", strings.Repeat("h,", MaxKafkaSeeds+1)} {
		if _, err := (Target{Kind: "kafka", Host: bad, Port: 9092}).KafkaSeeds(); !errors.Is(err, ErrBadTarget) {
			t.Fatalf("aceitou bootstrap %q", bad)
		}
	}
}

func TestParseTargetReadsSASLOnlyForKafka(t *testing.T) {
	raw := input("kafka")
	raw["connection"].(map[string]any)["saslMechanism"] = "SCRAM-SHA-512"
	target, err := ParseTarget(raw, "kafka")
	if err != nil || target.SASLMechanism != "SCRAM-SHA-512" {
		t.Fatalf("mecanismo perdido: %+v %v", target, err)
	}
	raw = input("mongo")
	raw["connection"].(map[string]any)["saslMechanism"] = "PLAIN"
	if target, _ := ParseTarget(raw, "mongo"); target.SASLMechanism != "" {
		t.Fatal("SASL só vale no Kafka")
	}
	if _, err := kafkaOptions(Target{Kind: "kafka", Host: "b1", Port: 9092, SASLMechanism: "GSSAPI"}); !errors.Is(err, ErrKafkaSASL) {
		t.Fatal("mecanismo fora da lista deveria falhar")
	}
}

func TestScrubRemovesEveryKafkaSeed(t *testing.T) {
	target := Target{Kind: "kafka", Host: "kafka-a.interno,kafka-b.interno:9093", Port: 9092, Username: "leitor", Secret: "S3nh4-secreta"}
	err := errors.New("dial kafka-b.interno:9093 e kafka-a.interno:9092 falhou para leitor com S3nh4-secreta")
	message := Scrub(err, target)
	for _, leaked := range []string{"kafka-a", "kafka-b", "9093", "leitor", "S3nh4"} {
		if strings.Contains(message, leaked) {
			t.Fatalf("vazou %q em %q", leaked, message)
		}
	}
}

func TestParseKafkaConsume(t *testing.T) {
	request, err := ParseKafkaConsume(map[string]any{"topic": "pedidos.v1", "from": "latest", "count": float64(900), "limit": float64(900)})
	if err != nil {
		t.Fatal(err)
	}
	if request.Partition != -1 || request.Limit != MaxQueryRows || request.Count != MaxQueryRows {
		t.Fatalf("pedido errado: %+v", request)
	}
	request, err = ParseKafkaConsume(map[string]any{"topic": "x", "partition": float64(2), "from": "offset", "offset": float64(10)})
	if err != nil || request.Partition != 2 || request.Offset != 10 || request.Limit != DefaultQueryRows {
		t.Fatalf("pedido errado: %+v %v", request, err)
	}
	for _, bad := range []map[string]any{
		{"topic": "", "from": "earliest"},
		{"topic": "a b", "from": "earliest"},
		{"topic": "..", "from": "earliest"},
		{"topic": strings.Repeat("t", 250), "from": "earliest"},
		{"topic": "x", "from": "commit"},
		{"topic": "x", "from": "offset", "offset": float64(-1)},
		{"topic": "x", "from": "timestamp", "timestamp": float64(-5)},
		{"topic": "x", "from": "earliest", "partition": float64(-1)},
	} {
		if _, err := ParseKafkaConsume(bad); err == nil {
			t.Fatalf("aceitou %v", bad)
		}
	}
}

func TestKafkaBytes(t *testing.T) {
	if text, encoding, cut := kafkaBytes([]byte(`{"a":1}`), 100); text != `{"a":1}` || encoding != "text" || cut {
		t.Fatalf("texto: %q %s %v", text, encoding, cut)
	}
	binary := []byte{0xff, 0x00, 0xfe}
	if text, encoding, _ := kafkaBytes(binary, 100); encoding != "base64" || text != base64.StdEncoding.EncodeToString(binary) {
		t.Fatalf("binário: %q %s", text, encoding)
	}
	long := strings.Repeat("é", MaxKafkaValueBytes) // 2 bytes cada
	text, encoding, cut := kafkaBytes([]byte(long), MaxKafkaValueBytes)
	if !cut || encoding != "text" || len(text) > MaxKafkaValueBytes || !utf8.ValidString(text) {
		t.Fatalf("corte partiu o caractere: %d %s %v", len(text), encoding, cut)
	}
}

// kafkaTargets lê CONNECTOR_TEST_KAFKA (host:porta, sem SASL) e, se houver,
// CONNECTOR_TEST_KAFKA_SASL (host:porta:mecanismo:usuário:senha, separados por
// ponto e vírgula). Sem a primeira, pula.
func kafkaTarget(t *testing.T) Target {
	t.Helper()
	raw := os.Getenv("CONNECTOR_TEST_KAFKA")
	if raw == "" {
		t.Skip("CONNECTOR_TEST_KAFKA não definido")
	}
	host, port, ok := strings.Cut(raw, ":")
	number, _ := strconv.Atoi(port)
	if !ok || number == 0 {
		t.Fatal("CONNECTOR_TEST_KAFKA=host:porta")
	}
	return Target{Kind: "kafka", Host: host, Port: number}
}

func kafkaSASLTargets(t *testing.T) []Target {
	t.Helper()
	raw := os.Getenv("CONNECTOR_TEST_KAFKA_SASL")
	if raw == "" {
		t.Skip("CONNECTOR_TEST_KAFKA_SASL não definido")
	}
	targets := []Target{}
	for _, entry := range strings.Split(raw, ";") {
		parts := strings.SplitN(entry, ":", 5)
		if len(parts) != 5 {
			t.Fatal("CONNECTOR_TEST_KAFKA_SASL=host:porta:mecanismo:usuário:senha[;...]")
		}
		port, _ := strconv.Atoi(parts[1])
		targets = append(targets, Target{Kind: "kafka", Host: parts[0], Port: port, SASLMechanism: parts[2], Username: parts[3], Secret: parts[4]})
	}
	return targets
}

const probeTopic = "console-probe"
const probeGroup = "console-real-group"

// setupKafka cria o tópico de 3 partições com 100 mensagens em cada e um
// grupo real com offsets gravados, fora do caminho de leitura do conector.
func setupKafka(t *testing.T, target Target) (base time.Time) {
	t.Helper()
	ctx := context.Background()
	client, err := connectKafka(target, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	_, _ = admin.DeleteGroups(ctx, probeGroup)
	_, _ = admin.DeleteTopics(ctx, probeTopic)
	created := false
	for attempt := 0; attempt < 20 && !created; attempt++ {
		response, err := admin.CreateTopic(ctx, 3, 1, map[string]*string{"retention.ms": ptr("604800000")}, probeTopic)
		created = err == nil && response.Err == nil
		if !created {
			time.Sleep(250 * time.Millisecond) // a remoção anterior ainda corre
		}
	}
	if !created {
		t.Fatal("não criou o tópico de teste")
	}
	base = time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	records := []*kgo.Record{}
	for partition := int32(0); partition < 3; partition++ {
		for n := 0; n < 100; n++ {
			record := &kgo.Record{
				Topic:     probeTopic,
				Partition: partition,
				Key:       []byte(fmt.Sprintf("k-%d-%d", partition, n)),
				Value:     []byte(fmt.Sprintf(`{"p":%d,"n":%d}`, partition, n)),
				Timestamp: base.Add(time.Duration(n*3+int(partition)) * time.Second),
				Headers:   []kgo.RecordHeader{{Key: "origem", Value: []byte("teste")}},
			}
			if partition == 1 && n == 50 {
				record.Value = []byte{0xff, 0x00, 0xfe}
				record.Key = nil
			}
			if partition == 2 && n == 99 {
				record.Value = []byte(strings.Repeat("x", MaxKafkaValueBytes+100))
			}
			records = append(records, record)
		}
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	offsets := kadm.Offsets{}
	offsets.AddOffset(probeTopic, 0, 40, -1)
	offsets.AddOffset(probeTopic, 1, 100, -1)
	offsets.AddOffset(probeTopic, 2, 0, -1)
	committed, err := admin.CommitOffsets(ctx, probeGroup, offsets)
	if err != nil || committed.Error() != nil {
		t.Fatalf("commit do grupo real: %v %v", err, committed.Error())
	}
	t.Cleanup(func() {
		client, err := connectKafka(target)
		if err != nil {
			return
		}
		defer client.Close()
		admin := kadm.NewClient(client)
		_, _ = admin.DeleteGroups(context.Background(), probeGroup)
		_, _ = admin.DeleteTopics(context.Background(), probeTopic)
	})
	return base
}

func ptr(value string) *string { return &value }

func groupState(t *testing.T, target Target) (map[int32]int64, []string) {
	t.Helper()
	client, err := connectKafka(target)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	fetched, err := admin.FetchOffsets(context.Background(), probeGroup)
	if err != nil {
		t.Fatal(err)
	}
	offsets := map[int32]int64{}
	fetched.Each(func(response kadm.OffsetResponse) { offsets[response.Partition] = response.At })
	listed, err := admin.ListGroups(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return offsets, listed.Groups()
}

func TestPingKafka(t *testing.T) {
	target := kafkaTarget(t)
	result, err := PingKafka(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(result.Version, "Kafka ") || !strings.Contains(result.Version, "1 broker") {
		t.Fatalf("versão: %q", result.Version)
	}
}

func TestKafkaRefusesBrokerOutsideBootstrap(t *testing.T) {
	target := kafkaTarget(t)
	if target.Host != "localhost" {
		t.Skip("o teste anuncia localhost e disca por 127.0.0.1")
	}
	target.Host = "127.0.0.1"
	_, err := SchemaKafka(context.Background(), target)
	if err == nil || !strings.Contains(err.Error(), ErrKafkaBroker.Error()) {
		t.Fatalf("discou para broker fora do bootstrap: %v", err)
	}
}

func TestSchemaKafkaTopicsAndGroupLag(t *testing.T) {
	target := kafkaTarget(t)
	setupKafka(t, target)
	result, err := SchemaKafka(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	var topic *KafkaTopic
	for i := range result.Topics {
		if result.Topics[i].Name == probeTopic {
			topic = &result.Topics[i]
		}
		if strings.HasPrefix(result.Topics[i].Name, "__") {
			t.Fatalf("tópico interno na árvore: %s", result.Topics[i].Name)
		}
	}
	if topic == nil || len(topic.Partitions) != 3 || topic.Messages != 300 || topic.ReplicationFactor != 1 {
		t.Fatalf("tópico: %+v", topic)
	}
	if topic.Partitions[0].StartOffset != 0 || topic.Partitions[0].EndOffset != 100 || len(topic.Partitions[0].ISR) != 1 {
		t.Fatalf("partição: %+v", topic.Partitions[0])
	}
	found := false
	for _, config := range topic.Configs {
		found = found || (config.Name == "retention.ms" && config.Value == "604800000")
	}
	if !found {
		t.Fatalf("configs: %+v", topic.Configs)
	}
	var group *KafkaGroup
	for i := range result.Groups {
		if result.Groups[i].Name == probeGroup {
			group = &result.Groups[i]
		}
	}
	// 60 na partição 0, 0 na 1 e 100 na 2.
	if group == nil || group.Lag != 160 || len(group.Topics) != 1 || len(group.Topics[0].Partitions) != 3 {
		t.Fatalf("grupo: %+v", group)
	}
	if p := group.Topics[0].Partitions[0]; p.Committed != 40 || p.End != 100 || p.Lag != 60 {
		t.Fatalf("lag da partição 0: %+v", p)
	}
	if len(topic.Groups) != 1 || topic.Groups[0].Lag != 160 {
		t.Fatalf("lag no tópico: %+v", topic.Groups)
	}
}

func TestConsumeKafka(t *testing.T) {
	target := kafkaTarget(t)
	base := setupKafka(t, target)
	ctx := context.Background()
	before, groupsBefore := groupState(t, target)

	consume := func(input map[string]any) KafkaConsumeResult {
		t.Helper()
		input["topic"] = probeTopic
		request, err := ParseKafkaConsume(input)
		if err != nil {
			t.Fatal(err)
		}
		result, err := ConsumeKafka(ctx, target, request)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	// Começo de uma partição, limite 100: a partição inteira, sem sobra.
	result := consume(map[string]any{"from": "earliest", "partition": float64(0), "limit": float64(100)})
	if result.RowCount != 100 || result.Truncated || result.Messages[0].Offset != 0 || result.Messages[99].Offset != 99 {
		t.Fatalf("earliest: %d %v", result.RowCount, result.Truncated)
	}
	first := result.Messages[0]
	if first.Key == nil || *first.Key != "k-0-0" || *first.Value != `{"p":0,"n":0}` || first.ValueEncoding != "text" {
		t.Fatalf("mensagem: %+v", first)
	}
	if len(first.Headers) != 1 || first.Headers[0].Key != "origem" || first.Headers[0].Value != "teste" {
		t.Fatalf("headers: %+v", first.Headers)
	}
	if first.Timestamp != base.UnixMilli() {
		t.Fatalf("timestamp: %d != %d", first.Timestamp, base.UnixMilli())
	}

	// Todas as partições a partir do começo: para no limite e avisa.
	result = consume(map[string]any{"from": "earliest", "limit": float64(100)})
	if result.RowCount != 100 || !result.Truncated {
		t.Fatalf("todas: %d %v", result.RowCount, result.Truncated)
	}

	// A partir de um offset.
	result = consume(map[string]any{"from": "offset", "partition": float64(1), "offset": float64(45), "limit": float64(100)})
	if result.RowCount != 55 || result.Messages[0].Offset != 45 || result.Truncated {
		t.Fatalf("offset: %d %d", result.RowCount, result.Messages[0].Offset)
	}
	binary := result.Messages[5]
	if binary.Offset != 50 || binary.Key != nil || binary.ValueEncoding != "base64" || *binary.Value != base64.StdEncoding.EncodeToString([]byte{0xff, 0x00, 0xfe}) {
		t.Fatalf("binário: %+v", binary)
	}

	// A partir de um instante: n >= 90 em cada partição.
	result = consume(map[string]any{"from": "timestamp", "timestamp": float64(base.Add(270 * time.Second).UnixMilli()), "limit": float64(100)})
	if result.RowCount != 30 || result.Messages[0].Timestamp < base.Add(270*time.Second).UnixMilli() {
		t.Fatalf("timestamp: %d", result.RowCount)
	}

	// Últimas 5 de todas as partições: as 5 mais novas, em ordem de instante.
	result = consume(map[string]any{"from": "latest", "count": float64(5), "limit": float64(100)})
	if result.RowCount != 5 {
		t.Fatalf("latest: %d", result.RowCount)
	}
	last := result.Messages[4]
	if last.Partition != 2 || last.Offset != 99 || !last.Cut || !result.CellsCut || len(*last.Value) != MaxKafkaValueBytes || last.ValueSize != MaxKafkaValueBytes+100 {
		t.Fatalf("última: p%d o%d cut=%v tamanho=%d", last.Partition, last.Offset, last.Cut, last.ValueSize)
	}
	for i := 1; i < len(result.Messages); i++ {
		if result.Messages[i].Timestamp < result.Messages[i-1].Timestamp {
			t.Fatal("fora da ordem de instante")
		}
	}

	// Offset além do fim: nada, sem esperar.
	result = consume(map[string]any{"from": "offset", "partition": float64(0), "offset": float64(5000)})
	if result.RowCount != 0 || result.TimedOut {
		t.Fatalf("além do fim: %d %v", result.RowCount, result.TimedOut)
	}

	if _, err := ConsumeKafka(ctx, target, KafkaConsumeRequest{Topic: probeTopic, Partition: 9, From: "earliest", Limit: 10}); err == nil {
		t.Fatal("partição que não existe deveria falhar")
	}
	if _, err := ConsumeKafka(ctx, target, KafkaConsumeRequest{Topic: "nao-existe-" + strconv.Itoa(time.Now().Nanosecond()), Partition: -1, From: "earliest", Limit: 10}); err == nil {
		t.Fatal("tópico que não existe deveria falhar")
	}

	// Nenhuma leitura mexeu no grupo real nem criou grupo.
	after, groupsAfter := groupState(t, target)
	if fmt.Sprint(before) != fmt.Sprint(after) || before[0] != 40 {
		t.Fatalf("offsets do grupo mudaram: %v -> %v", before, after)
	}
	if fmt.Sprint(groupsBefore) != fmt.Sprint(groupsAfter) {
		t.Fatalf("grupos mudaram: %v -> %v", groupsBefore, groupsAfter)
	}
}

func TestConsumeKafkaCanceled(t *testing.T) {
	target := kafkaTarget(t)
	setupKafka(t, target)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := ConsumeKafka(ctx, target, KafkaConsumeRequest{Topic: probeTopic, Partition: -1, From: "earliest", Limit: 500})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelado: %v", err)
	}
	// Cancelar no meio: volta cancelado (ou já terminou) sem esperar o prazo.
	ctx, cancel = context.WithCancel(context.Background())
	go func() { time.Sleep(300 * time.Millisecond); cancel() }()
	started := time.Now()
	_, err = ConsumeKafka(ctx, target, KafkaConsumeRequest{Topic: probeTopic, Partition: -1, From: "earliest", Limit: 500})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("erro: %v", err)
	}
	if time.Since(started) > 5*time.Second {
		t.Fatal("cancelar não parou a leitura")
	}
}

func TestKafkaSASL(t *testing.T) {
	for _, target := range kafkaSASLTargets(t) {
		t.Run(target.SASLMechanism, func(t *testing.T) {
			if _, err := PingKafka(context.Background(), target); err != nil {
				t.Fatal(err)
			}
			wrong := target
			wrong.Secret = "senha-errada-123"
			_, err := PingKafka(context.Background(), wrong)
			if err == nil {
				t.Fatal("senha errada deveria falhar")
			}
			if message := Scrub(err, wrong); strings.Contains(message, "senha-errada") || strings.Contains(message, wrong.Username) {
				t.Fatalf("vazou: %s", message)
			}
		})
	}
}
