package connectors

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestParseMongoDocumentKeepsOrderAndExtendedJSON(t *testing.T) {
	doc, err := ParseMongoDocument(`{"b": 1, "a": {"$oid": "65f0c0ffee0000000000abcd"}, "d": {"$date": "2026-01-02T03:04:05Z"}}`)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc) != 3 || doc[0].Key != "b" || doc[1].Key != "a" || doc[2].Key != "d" {
		t.Fatalf("ordem perdida: %v", doc)
	}
	if _, ok := doc[1].Value.(bson.ObjectID); !ok {
		t.Fatalf("$oid não virou ObjectID: %T", doc[1].Value)
	}
	if _, ok := doc[2].Value.(bson.DateTime); !ok {
		t.Fatalf("$date não virou data: %T", doc[2].Value)
	}
	if empty, err := ParseMongoDocument("   "); err != nil || len(empty) != 0 {
		t.Fatal("texto vazio deveria ser documento vazio")
	}
	for _, bad := range []string{`[1]`, `{"a":`, `"x"`, `{"a": function() {}}`} {
		if _, err := ParseMongoDocument(bad); err == nil {
			t.Fatalf("aceitou %q", bad)
		}
	}
}

func TestMongoGuardRefusesWritesAndCode(t *testing.T) {
	filters := []string{
		`{"$where": "sleep(30000)"}`,
		`{"a": 1, "$where": "sleep(30000) || true"}`,
		`{"$expr": {"$function": {"body": "function() { return true }", "args": [], "lang": "js"}}}`,
		`{"$or": [{"a": 1}, {"$and": [{"$where": "true"}]}]}`,
	}
	for _, text := range filters {
		if _, err := ParseMongoDocument(text); !errors.Is(err, ErrMongoForbidden) {
			t.Fatalf("filtro aceito: %s (%v)", text, err)
		}
	}
	pipelines := []string{
		`[{"$out": "copia"}]`,
		`[{"$match": {}}, {"$merge": {"into": "copia"}}]`,
		`[{"$facet": {"a": [{"$match": {}}], "b": [{"$merge": "copia"}]}}]`,
		`[{"$lookup": {"from": "x", "pipeline": [{"$out": "y"}], "as": "z"}}]`,
		`[{"$unionWith": {"coll": "x", "pipeline": [{"$facet": {"a": [{"$out": "y"}]}}]}}]`,
		`[{"$group": {"_id": null, "x": {"$accumulator": {"init": "function() {}"}}}}]`,
		`[{"$match": {"$where": "sleep(30000)"}}]`,
		`[{"$currentOp": {"allUsers": true}}]`,
		`[{"$listSessions": {}}]`,
	}
	for _, text := range pipelines {
		if _, err := ParseMongoPipeline(text); !errors.Is(err, ErrMongoForbidden) {
			t.Fatalf("pipeline aceito: %s (%v)", text, err)
		}
	}
	if _, err := ParseMongoDocument(`{"nome": "$where", "texto": "$out"}`); err != nil {
		t.Fatalf("string com $ é só valor: %v", err)
	}
	if _, err := ParseMongoPipeline(`[{"$match": {"a": {"$gt": 1}}}, {"$group": {"_id": "$a", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}]`); err != nil {
		t.Fatal(err)
	}
}

func TestParseMongoPipelineShape(t *testing.T) {
	for _, bad := range []string{
		`{"$match": {}}`,
		`[], "q": 1`,
		`[{"$match": {}, "$limit": 1}]`,
		`[1]`,
		`[{"$match": {}}`,
	} {
		if _, err := ParseMongoPipeline(bad); err == nil {
			t.Fatalf("aceitou %q", bad)
		}
	}
	if _, err := ParseMongoPipeline(`[]`); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseMongoDocument(`{"a": "` + strings.Repeat("x", MaxMongoTextLength) + `"}`); !errors.Is(err, ErrBadQuery) {
		t.Fatal("texto longo demais deveria falhar")
	}
	deep := strings.Repeat(`{"a":`, MaxMongoDepth+2) + "1" + strings.Repeat("}", MaxMongoDepth+2)
	if _, err := ParseMongoDocument(deep); err == nil {
		t.Fatal("documento fundo demais deveria falhar")
	}
}

func TestParseMongoQuery(t *testing.T) {
	target := Target{Kind: "mongo", Database: "app"}
	request, err := ParseMongoQuery(map[string]any{"collection": "pedidos", "mode": "find", "filter": `{"a": 1}`, "limit": float64(900)}, target)
	if err != nil {
		t.Fatal(err)
	}
	if request.Database != "app" || request.Limit != MaxQueryRows || len(request.Filter) != 1 {
		t.Fatalf("pedido errado: %+v", request)
	}
	request, err = ParseMongoQuery(map[string]any{"database": "outro", "collection": "x", "mode": "aggregate", "pipeline": `[]`}, target)
	if err != nil || request.Database != "outro" || request.Limit != DefaultQueryRows {
		t.Fatalf("pedido errado: %+v %v", request, err)
	}
	for _, input := range []map[string]any{
		{"collection": "x", "mode": "eval"},
		{"collection": "", "mode": "find"},
		{"collection": "$cmd", "mode": "find"},
		{"database": "a/b", "collection": "x", "mode": "find"},
		{"collection": "x", "mode": "find", "skip": float64(-1)},
		{"collection": "x", "mode": "find", "filter": `{"$where": "true"}`},
		{"collection": "x", "mode": "aggregate", "pipeline": `[{"$out": "y"}]`},
	} {
		if _, err := ParseMongoQuery(input, target); err == nil {
			t.Fatalf("aceitou %v", input)
		}
	}
	if _, err := ParseMongoQuery(map[string]any{"collection": "x", "mode": "find"}, Target{Kind: "mongo"}); !errors.Is(err, ErrMongoBadName) {
		t.Fatal("sem banco na conexão nem no pedido deveria falhar")
	}
}

func TestParseTargetReadsAuthSourceOnlyForMongo(t *testing.T) {
	raw := input("mongo")
	raw["connection"].(map[string]any)["authSource"] = "admin2"
	target, err := ParseTarget(raw, "mongo")
	if err != nil || target.AuthSource != "admin2" {
		t.Fatalf("authSource perdido: %+v %v", target, err)
	}
	raw = input("postgres")
	raw["connection"].(map[string]any)["authSource"] = "admin2"
	if target, _ := ParseTarget(raw, "postgres"); target.AuthSource != "" {
		t.Fatal("authSource só vale no Mongo")
	}
}

// mongoTarget lê CONNECTOR_TEST_MONGO (host:port:user:senha:banco). Sem, pula.
func mongoTarget(t *testing.T) Target {
	t.Helper()
	raw := os.Getenv("CONNECTOR_TEST_MONGO")
	if raw == "" {
		t.Skip("CONNECTOR_TEST_MONGO não definido")
	}
	parts := strings.SplitN(raw, ":", 5)
	if len(parts) != 5 {
		t.Fatal("CONNECTOR_TEST_MONGO=host:port:user:senha:banco")
	}
	port, _ := strconv.Atoi(parts[1])
	return Target{Kind: "mongo", Host: parts[0], Port: port, Username: parts[2], Secret: parts[3], Database: parts[4]}
}

// setupMongo grava a massa de teste fora do caminho só leitura.
func setupMongo(t *testing.T, target Target) {
	t.Helper()
	ctx := context.Background()
	client, err := connectMongo(target)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(client)
	database := client.Database(target.Database)
	if err := database.Drop(ctx); err != nil {
		t.Fatal(err)
	}
	docs := make([]any, 0, 1000)
	for n := 0; n < 1000; n++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: n},
			{Key: "n", Value: n},
			{Key: "par", Value: n%2 == 0},
			{Key: "nested", Value: bson.D{{Key: "x", Value: "v" + strconv.Itoa(n)}}},
			{Key: "tags", Value: bson.A{"a", "b"}},
			{Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "S" + strconv.Itoa(n)}}}},
			{Key: "quando", Value: bson.NewDateTimeFromTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))},
		})
	}
	probe := database.Collection("probe")
	if _, err := probe.InsertMany(ctx, docs); err != nil {
		t.Fatal(err)
	}
	if _, err := probe.Indexes().CreateOne(ctx, mongoIndex(bson.D{{Key: "n", Value: -1}}, true)); err != nil {
		t.Fatal(err)
	}
	big := bson.D{{Key: "_id", Value: "grande"}, {Key: "texto", Value: strings.Repeat("x", MaxMongoDocumentBytes+10)}}
	if _, err := database.Collection("grande").InsertOne(ctx, big); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client, err := connectMongo(target)
		if err != nil {
			return
		}
		defer disconnectMongo(client)
		_ = client.Database(target.Database).Drop(context.Background())
	})
}

func mongoIndex(keys bson.D, unique bool) mongo.IndexModel {
	return mongo.IndexModel{Keys: keys, Options: options.Index().SetUnique(unique)}
}

func TestPingMongo(t *testing.T) {
	target := mongoTarget(t)
	result, err := PingMongo(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(result.Version, "MongoDB ") {
		t.Fatalf("versão: %q", result.Version)
	}
}

func TestQueryMongoFindAndAggregate(t *testing.T) {
	target := mongoTarget(t)
	setupMongo(t, target)
	ctx := context.Background()

	result, err := QueryMongo(ctx, target, MongoQueryRequest{Database: target.Database, Collection: "probe", Mode: "find", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowCount != 100 || !result.Truncated {
		t.Fatalf("limite: %d truncado=%v", result.RowCount, result.Truncated)
	}
	if !strings.HasPrefix(result.Documents[0], `{"_id":0,"n":0,"par":true,"nested":{"x":"v0"}`) {
		t.Fatalf("documento fora da ordem do servidor ou fora do EJSON relaxado: %s", result.Documents[0])
	}
	if !strings.Contains(result.Documents[0], `"quando":{"$date":"2026-01-02T03:04:05Z"}`) {
		t.Fatalf("data fora do EJSON relaxado: %s", result.Documents[0])
	}

	request, err := ParseMongoQuery(map[string]any{
		"collection": "probe", "mode": "find",
		"filter": `{"n": {"$gte": 990}}`, "projection": `{"n": 1, "_id": 0}`, "sort": `{"n": -1}`, "skip": float64(1), "limit": float64(100),
	}, target)
	if err != nil {
		t.Fatal(err)
	}
	result, err = QueryMongo(ctx, target, request)
	if err != nil {
		t.Fatal(err)
	}
	if result.RowCount != 9 || result.Truncated || result.Documents[0] != `{"n":998}` {
		t.Fatalf("find: %d %v %v", result.RowCount, result.Truncated, result.Documents)
	}

	request, err = ParseMongoQuery(map[string]any{
		"collection": "probe", "mode": "aggregate",
		"pipeline": `[{"$group": {"_id": "$par", "total": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`,
	}, target)
	if err != nil {
		t.Fatal(err)
	}
	result, err = QueryMongo(ctx, target, request)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(result.Documents, ",") != `{"_id":false,"total":500},{"_id":true,"total":500}` {
		t.Fatalf("aggregate: %v", result.Documents)
	}

	result, err = QueryMongo(ctx, target, MongoQueryRequest{Database: target.Database, Collection: "grande", Mode: "find", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if !result.CellsCut || !strings.HasPrefix(result.Documents[0], `{"_id":"grande","…":"documento de 64 KB`) {
		t.Fatalf("documento grande deveria voltar cortado: %v %.80s", result.CellsCut, result.Documents[0])
	}
}

// Mesmo chamando QueryMongo direto (sem ParseMongoQuery), $out e $merge são
// recusados e nada é gravado.
func TestQueryMongoRefusesWrites(t *testing.T) {
	target := mongoTarget(t)
	setupMongo(t, target)
	ctx := context.Background()
	for _, pipeline := range []bson.A{
		{bson.D{{Key: "$out", Value: "copia"}}},
		{bson.D{{Key: "$facet", Value: bson.D{{Key: "a", Value: bson.A{bson.D{{Key: "$merge", Value: "copia"}}}}}}}},
		{bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: "probe"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$out", Value: "copia"}}}}, {Key: "as", Value: "x"}}}}},
	} {
		_, err := QueryMongo(ctx, target, MongoQueryRequest{Database: target.Database, Collection: "probe", Mode: "aggregate", Pipeline: pipeline, Limit: 10})
		if !errors.Is(err, ErrMongoForbidden) {
			t.Fatalf("escrita aceita: %v", err)
		}
	}
	_, err := QueryMongo(ctx, target, MongoQueryRequest{Database: target.Database, Collection: "probe", Mode: "find",
		Filter: bson.D{{Key: "$where", Value: "sleep(30000)"}}, Limit: 10})
	if !errors.Is(err, ErrMongoForbidden) {
		t.Fatalf("$where aceito: %v", err)
	}
	client, err := connectMongo(target)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(client)
	names, err := client.Database(target.Database).ListCollectionNames(ctx, bson.D{{Key: "name", Value: "copia"}})
	if err != nil || len(names) != 0 {
		t.Fatalf("coleção gravada: %v %v", names, err)
	}
}

// Cancelar para a operação no servidor: ela some do $currentOp em vez de
// rodar até o maxTimeMS. O mongod já interrompe quando o socket cai; o
// killSessions é o reforço para quando não percebe. O $where aqui só é
// possível chamando o executor interno, que pula a recusa de operadores.
func TestQueryMongoCancelStopsServerOperation(t *testing.T) {
	target := mongoTarget(t)
	setupMongo(t, target)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := runMongoQuery(ctx, target, MongoQueryRequest{Database: target.Database, Collection: "probe", Mode: "find",
			Filter: bson.D{{Key: "$where", Value: "sleep(50) || true"}}, Sort: bson.D{{Key: "nested.x", Value: 1}}, Limit: 10})
		done <- err
	}()
	time.Sleep(1500 * time.Millisecond)
	if running := mongoAgentOps(t, target); running == 0 {
		t.Fatal("a consulta lenta deveria estar rodando")
	}
	started := time.Now()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queria context.Canceled, veio %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelar não voltou")
	}
	for time.Since(started) < 3*time.Second {
		if mongoAgentOps(t, target) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("a operação continuou no servidor depois de cancelar")
}

func mongoAgentOps(t *testing.T, target Target) int {
	t.Helper()
	client, err := connectMongo(target)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(client)
	cursor, err := client.Database("admin").Aggregate(context.Background(), bson.A{
		bson.D{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}}}},
		bson.D{{Key: "$match", Value: bson.D{{Key: "command.comment", Value: "console-agent"}, {Key: "ns", Value: target.Database + ".probe"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var ops []bson.M
	if err := cursor.All(context.Background(), &ops); err != nil {
		t.Fatal(err)
	}
	return len(ops)
}

func TestSchemaMongo(t *testing.T) {
	target := mongoTarget(t)
	setupMongo(t, target)
	result, err := SchemaMongo(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if result.Database != target.Database || len(result.Databases) != 1 {
		t.Fatalf("bancos: %+v", result.Databases)
	}
	var probe *MongoCollection
	for index := range result.Databases[0].Collections {
		if result.Databases[0].Collections[index].Name == "probe" {
			probe = &result.Databases[0].Collections[index]
		}
	}
	if probe == nil || probe.EstimatedCount != 1000 || !probe.Sampled {
		t.Fatalf("coleção probe: %+v", probe)
	}
	if len(probe.Indexes) != 2 || probe.Indexes[1].Keys != `{"n":-1}` || !probe.Indexes[1].Unique {
		t.Fatalf("índices: %+v", probe.Indexes)
	}
	fields := map[string]string{}
	for _, field := range probe.Fields {
		fields[field.Name] = strings.Join(field.Types, ",")
	}
	want := map[string]string{"_id": "int", "n": "int", "par": "bool", "nested": "object", "nested.x": "string",
		"tags": "array", "items": "array", "items.sku": "string", "quando": "date"}
	for name, kind := range want {
		if fields[name] != kind {
			t.Fatalf("campo %s: queria %s, veio %q (%v)", name, kind, fields[name], fields)
		}
	}

	// Sem banco na conexão: lista os bancos visíveis, sem local e config.
	all := target
	all.Database = ""
	result, err = SchemaMongo(context.Background(), all)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, database := range result.Databases {
		seen[database.Name] = true
	}
	if !seen[target.Database] || seen["local"] || seen["config"] {
		t.Fatalf("bancos: %v", seen)
	}
}

func TestMongoErrorIsScrubbed(t *testing.T) {
	target := mongoTarget(t)
	target.Secret = "senha-errada-123"
	_, err := PingMongo(context.Background(), target)
	if err == nil {
		t.Fatal("senha errada deveria falhar")
	}
	message := Scrub(err, target)
	for _, leaked := range []string{target.Secret, target.Username, target.Address()} {
		if strings.Contains(message, leaked) {
			t.Fatalf("erro vazou %q: %s", leaked, message)
		}
	}
}
