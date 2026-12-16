package connectors

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// MaxMongoDocumentBytes é o teto de um documento no resultado, em EJSON. O
// que passa disso volta só com o _id e um aviso.
const MaxMongoDocumentBytes = 64 << 10

// mongoCutKey marca o documento que passou do teto.
const mongoCutKey = "…"

// mongoOptions monta o cliente só com o alvo fixo: conexão direta (o driver
// não descobre nem disca para outros membros do replica set), sem URI, sem
// variável de ambiente, e `timeoutMS` de 15 s, que o driver manda como
// `maxTimeMS` em cada comando.
func mongoOptions(t Target) *options.ClientOptions {
	opts := options.Client().
		SetHosts([]string{t.Address()}).
		SetDirect(true).
		SetAppName("console-agent").
		SetConnectTimeout(ConnectTimeout).
		SetServerSelectionTimeout(ConnectTimeout).
		SetTimeout(StatementTimeout).
		SetMaxPoolSize(4).
		SetRetryWrites(false).
		SetRetryReads(false).
		SetReadPreference(readpref.SecondaryPreferred())
	if t.Username != "" {
		source := t.AuthSource
		if source == "" {
			source = "admin"
		}
		opts.SetAuth(options.Credential{Username: t.Username, Password: t.Secret, AuthSource: source})
	}
	if t.TLS {
		opts.SetTLSConfig(&tls.Config{ServerName: t.Host, MinVersion: tls.VersionTLS12})
	}
	return opts
}

func connectMongo(t Target) (*mongo.Client, error) {
	return mongo.Connect(mongoOptions(t))
}

func disconnectMongo(client *mongo.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = client.Disconnect(ctx)
}

// PingMongo roda `hello` e lê a versão em `buildInfo`.
func PingMongo(ctx context.Context, t Target) (PingResult, error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	client, err := connectMongo(t)
	if err != nil {
		return PingResult{}, err
	}
	defer disconnectMongo(client)
	admin := client.Database("admin")
	if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Err(); err != nil {
		return PingResult{}, err
	}
	var info struct {
		Version string `bson:"version"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info); err != nil {
		return PingResult{}, err
	}
	return PingResult{Version: "MongoDB " + info.Version, LatencyMs: time.Since(started).Milliseconds()}, nil
}

// MongoQueryRequest é a consulta estruturada que a API pede. Não existe texto
// livre: só find ou aggregate numa coleção.
type MongoQueryRequest struct {
	Database   string
	Collection string
	Mode       string
	Filter     bson.D
	Projection bson.D
	Sort       bson.D
	Pipeline   bson.A
	Limit      int
	Skip       int
}

// MaxMongoSkip evita pular milhões de documentos a cada página.
const MaxMongoSkip = 100000

// ParseMongoQuery lê o pedido. Filtro, projeção, sort e pipeline chegam como
// texto em JSON estendido e passam pela recusa de operadores antes do driver.
func ParseMongoQuery(input map[string]any, t Target) (MongoQueryRequest, error) {
	request := MongoQueryRequest{
		Database:   stringOf(input["database"]),
		Collection: stringOf(input["collection"]),
		Mode:       stringOf(input["mode"]),
		Limit:      intOf(input["limit"]),
		Skip:       intOf(input["skip"]),
	}
	if request.Database == "" {
		request.Database = t.Database
	}
	if err := CheckMongoName(request.Database, true); err != nil {
		return MongoQueryRequest{}, err
	}
	if err := CheckMongoName(request.Collection, false); err != nil {
		return MongoQueryRequest{}, err
	}
	if request.Limit < 1 {
		request.Limit = DefaultQueryRows
	}
	if request.Limit > MaxQueryRows {
		request.Limit = MaxQueryRows
	}
	if request.Skip < 0 || request.Skip > MaxMongoSkip {
		return MongoQueryRequest{}, fmt.Errorf("skip deve estar entre 0 e %d", MaxMongoSkip)
	}
	text := func(key string) string {
		value, _ := input[key].(string)
		return value
	}
	var err error
	switch request.Mode {
	case "find":
		if request.Filter, err = ParseMongoDocument(text("filter")); err != nil {
			return MongoQueryRequest{}, err
		}
		if request.Projection, err = ParseMongoDocument(text("projection")); err != nil {
			return MongoQueryRequest{}, err
		}
		if request.Sort, err = ParseMongoDocument(text("sort")); err != nil {
			return MongoQueryRequest{}, err
		}
	case "aggregate":
		if request.Pipeline, err = ParseMongoPipeline(text("pipeline")); err != nil {
			return MongoQueryRequest{}, err
		}
	default:
		return MongoQueryRequest{}, ErrMongoBadMode
	}
	return request, nil
}

// MongoQueryResult volta cada documento como texto em EJSON relaxado, na
// ordem das chaves do servidor (jsonb da API reordenaria um objeto).
type MongoQueryResult struct {
	Documents  []string `json:"documents"`
	RowCount   int      `json:"rowCount"`
	Truncated  bool     `json:"truncated"`
	CellsCut   bool     `json:"cellsCut"`
	DurationMs int64    `json:"durationMs"`
}

// QueryMongo roda find ou aggregate de leitura (plano 13). A recusa de
// operadores já aconteceu no ParseMongoQuery; aqui ela roda de novo para quem
// chamar sem passar por lá.
func QueryMongo(ctx context.Context, t Target, req MongoQueryRequest) (MongoQueryResult, error) {
	for _, value := range []any{req.Filter, req.Projection, req.Sort, req.Pipeline} {
		if err := CheckMongoValue(value); err != nil {
			return MongoQueryResult{}, err
		}
	}
	return runMongoQuery(ctx, t, req)
}

func runMongoQuery(ctx context.Context, t Target, req MongoQueryRequest) (MongoQueryResult, error) {
	ctx, cancel := context.WithTimeout(ctx, StatementTimeout+ConnectTimeout+5*time.Second)
	defer cancel()
	client, err := connectMongo(t)
	if err != nil {
		return MongoQueryResult{}, err
	}
	defer disconnectMongo(client)
	session, err := client.StartSession()
	if err != nil {
		return MongoQueryResult{}, err
	}
	defer session.EndSession(context.Background())
	stop := killMongoOnCancel(ctx, client, session)
	defer stop()

	started := time.Now()
	out, err := readMongo(mongo.NewSessionContext(ctx, session), client.Database(req.Database).Collection(req.Collection), req)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return MongoQueryResult{}, context.Canceled
		}
		return MongoQueryResult{}, err
	}
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

func readMongo(ctx context.Context, collection *mongo.Collection, req MongoQueryRequest) (MongoQueryResult, error) {
	batch := int32(req.Limit + 1)
	var cursor *mongo.Cursor
	var err error
	if req.Mode == "aggregate" {
		pipeline := append(bson.A{}, req.Pipeline...)
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: req.Limit + 1}})
		cursor, err = collection.Aggregate(ctx, pipeline,
			options.Aggregate().SetBatchSize(batch).SetAllowDiskUse(false).SetComment("console-agent"))
	} else {
		opts := options.Find().SetLimit(int64(req.Limit + 1)).SetBatchSize(batch).SetComment("console-agent")
		if req.Skip > 0 {
			opts.SetSkip(int64(req.Skip))
		}
		if len(req.Projection) > 0 {
			opts.SetProjection(req.Projection)
		}
		if len(req.Sort) > 0 {
			opts.SetSort(req.Sort)
		}
		filter := req.Filter
		if filter == nil {
			filter = bson.D{}
		}
		cursor, err = collection.Find(ctx, filter, opts)
	}
	if err != nil {
		return MongoQueryResult{}, err
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = cursor.Close(closing)
	}()
	out := MongoQueryResult{Documents: []string{}}
	size := 0
	for cursor.Next(ctx) {
		if len(out.Documents) >= req.Limit || size > MaxResultBytes {
			out.Truncated = true
			break
		}
		text, cut, err := mongoDocumentText(cursor.Current)
		if err != nil {
			return MongoQueryResult{}, err
		}
		out.CellsCut = out.CellsCut || cut
		size += len(text)
		out.Documents = append(out.Documents, text)
	}
	if err := cursor.Err(); err != nil && !out.Truncated {
		return MongoQueryResult{}, err
	}
	out.RowCount = len(out.Documents)
	return out, nil
}

// mongoDocumentText serializa em EJSON relaxado. Documento grande demais
// volta só com o _id e o tamanho.
func mongoDocumentText(raw bson.Raw) (string, bool, error) {
	text, err := bson.MarshalExtJSON(raw, false, false)
	if err != nil {
		return "", false, err
	}
	if len(text) <= MaxMongoDocumentBytes {
		return string(text), false, nil
	}
	stub := bson.D{}
	if id, err := raw.LookupErr("_id"); err == nil {
		stub = append(stub, bson.E{Key: "_id", Value: id})
	}
	stub = append(stub, bson.E{Key: mongoCutKey, Value: fmt.Sprintf("documento de %d KB cortado na leitura", len(text)>>10)})
	short, err := bson.MarshalExtJSON(stub, false, false)
	if err != nil {
		return "", false, err
	}
	return string(short), true, nil
}

// killMongoOnCancel: se quem pediu cancelar (não o prazo), manda
// killSessions da sessão da consulta por outra conexão do pool. O driver já
// fecha o socket e o mongod costuma interromper sozinho; o kill cobre o
// estágio que não confere a conexão. Matar a própria sessão não pede
// privilégio extra. `stop` espera o kill terminar antes do Disconnect.
func killMongoOnCancel(ctx context.Context, client *mongo.Client, session *mongo.Session) (stop func()) {
	done := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		select {
		case <-done:
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				killMongoSession(client, session)
			}
		}
	}()
	return func() {
		close(done)
		wait.Wait()
	}
}

func killMongoSession(client *mongo.Client, session *mongo.Session) {
	ctx, cancel := context.WithTimeout(context.Background(), ConnectTimeout)
	defer cancel()
	_ = client.Database("admin").RunCommand(ctx, bson.D{{Key: "killSessions", Value: bson.A{session.ID()}}}).Err()
}

// mongoTypeName é o nome do tipo BSON como o Compass mostra.
func mongoTypeName(kind bson.Type) string {
	name := kind.String()
	switch kind {
	case bson.TypeEmbeddedDocument:
		return "object"
	case bson.TypeObjectID:
		return "objectId"
	case bson.TypeDateTime:
		return "date"
	case bson.TypeInt32:
		return "int"
	case bson.TypeInt64:
		return "long"
	case bson.TypeDecimal128:
		return "decimal"
	case bson.TypeBoolean:
		return "bool"
	}
	return strings.TrimSpace(name)
}
