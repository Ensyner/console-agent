package connectors

import (
	"context"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Limites do schema do Mongo (plano 13).
const (
	MongoSampleSize        = 20
	MaxMongoSampled        = 300
	MaxMongoFields         = 100
	MaxMongoIndexes        = 64
	maxMongoFieldDepth     = 3
	mongoSchemaCallTimeout = 5 * time.Second
)

type MongoIndex struct {
	Name   string `json:"name"`
	Keys   string `json:"keys"`
	Unique bool   `json:"unique"`
}

// MongoField é um caminho (a.b.c) visto na amostra e os tipos encontrados.
type MongoField struct {
	Name  string   `json:"name"`
	Types []string `json:"types"`
}

type MongoCollection struct {
	Name           string       `json:"name"`
	Kind           string       `json:"kind"`
	EstimatedCount int64        `json:"estimatedCount"`
	Indexes        []MongoIndex `json:"indexes"`
	Fields         []MongoField `json:"fields"`
	Sampled        bool         `json:"sampled"`
}

type MongoDatabase struct {
	Name        string            `json:"name"`
	Collections []MongoCollection `json:"collections"`
}

type MongoSchemaResult struct {
	Database   string          `json:"database"`
	Databases  []MongoDatabase `json:"databases"`
	Truncated  bool            `json:"truncated"`
	DurationMs int64           `json:"durationMs"`
}

// SchemaMongo lista bancos, coleções, contagem estimada, índices e os campos
// inferidos de uma amostra de 20 documentos por coleção. Com banco na conexão,
// só ele; sem, os bancos que o usuário pode ver, menos local e config.
func SchemaMongo(ctx context.Context, t Target) (MongoSchemaResult, error) {
	ctx, cancel := context.WithTimeout(ctx, StatementTimeout+ConnectTimeout+5*time.Second)
	defer cancel()
	client, err := connectMongo(t)
	if err != nil {
		return MongoSchemaResult{}, err
	}
	defer disconnectMongo(client)
	started := time.Now()

	names := []string{t.Database}
	if t.Database == "" {
		names, err = client.ListDatabaseNames(ctx, bson.D{}, options.ListDatabases().SetAuthorizedDatabases(true))
		if err != nil {
			return MongoSchemaResult{}, err
		}
		names = without(names, "local", "config")
		sort.Strings(names)
	}
	out := MongoSchemaResult{Database: t.Database, Databases: []MongoDatabase{}}
	if len(names) > MaxDatabases {
		names, out.Truncated = names[:MaxDatabases], true
	}
	budget, sampled := MaxSchemaTables, 0
	for _, name := range names {
		database := MongoDatabase{Name: name, Collections: []MongoCollection{}}
		specs, err := client.Database(name).ListCollectionSpecifications(ctx,
			bson.D{{Key: "name", Value: bson.D{{Key: "$not", Value: bson.Regex{Pattern: `^system\.`}}}}})
		if err != nil {
			if ctx.Err() != nil {
				return MongoSchemaResult{}, err
			}
			out.Databases = append(out.Databases, database)
			continue
		}
		sort.Slice(specs, func(a, b int) bool { return specs[a].Name < specs[b].Name })
		for _, spec := range specs {
			if budget == 0 {
				out.Truncated = true
				break
			}
			budget--
			collection := describeMongoCollection(ctx, client.Database(name).Collection(spec.Name), spec, sampled < MaxMongoSampled)
			if collection.Sampled {
				sampled++
			}
			database.Collections = append(database.Collections, collection)
		}
		out.Databases = append(out.Databases, database)
		if ctx.Err() != nil {
			return MongoSchemaResult{}, ctx.Err()
		}
	}
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

// describeMongoCollection lê o que dá: uma falha (view sem índice, coleção
// sem permissão) deixa o campo vazio em vez de derrubar a árvore inteira.
func describeMongoCollection(ctx context.Context, collection *mongo.Collection, spec mongo.CollectionSpecification, sample bool) MongoCollection {
	out := MongoCollection{Name: spec.Name, Kind: spec.Type, EstimatedCount: -1, Indexes: []MongoIndex{}, Fields: []MongoField{}}
	if out.Kind == "" {
		out.Kind = "collection"
	}
	if out.Kind == "view" {
		return out
	}
	call := func() (context.Context, context.CancelFunc) { return context.WithTimeout(ctx, mongoSchemaCallTimeout) }

	countCtx, cancel := call()
	if count, err := collection.EstimatedDocumentCount(countCtx); err == nil {
		out.EstimatedCount = count
	}
	cancel()

	indexCtx, cancel := call()
	if specs, err := collection.Indexes().ListSpecifications(indexCtx); err == nil {
		for _, index := range specs {
			if len(out.Indexes) >= MaxMongoIndexes {
				break
			}
			keys, _ := bson.MarshalExtJSON(index.KeysDocument, false, false)
			out.Indexes = append(out.Indexes, MongoIndex{Name: index.Name, Keys: string(keys), Unique: index.Unique != nil && *index.Unique})
		}
	}
	cancel()

	if !sample {
		return out
	}
	sampleCtx, cancel := call()
	defer cancel()
	cursor, err := collection.Find(sampleCtx, bson.D{}, options.Find().SetLimit(MongoSampleSize).SetBatchSize(MongoSampleSize).SetComment("console-agent"))
	if err != nil {
		return out
	}
	defer cursor.Close(context.Background())
	fields := newFieldSet()
	for cursor.Next(sampleCtx) {
		fields.addDocument("", cursor.Current, 0)
	}
	out.Fields, out.Sampled = fields.list(), true
	return out
}

type fieldSet struct {
	order []string
	types map[string][]string
}

func newFieldSet() *fieldSet {
	return &fieldSet{types: map[string][]string{}}
}

func (f *fieldSet) add(path, kind string) {
	known, seen := f.types[path]
	if !seen {
		if len(f.order) >= MaxMongoFields {
			return
		}
		f.order = append(f.order, path)
	}
	for _, existing := range known {
		if existing == kind {
			return
		}
	}
	f.types[path] = append(known, kind)
}

// addDocument registra cada chave e desce em subdocumento e em documento
// dentro de array, até três níveis (o caminho é o mesmo do filtro: a.b.c).
func (f *fieldSet) addDocument(prefix string, doc bson.Raw, depth int) {
	elements, err := doc.Elements()
	if err != nil {
		return
	}
	for _, element := range elements {
		path := element.Key()
		if prefix != "" {
			path = prefix + "." + path
		}
		value := element.Value()
		f.add(path, mongoTypeName(value.Type))
		if depth+1 >= maxMongoFieldDepth {
			continue
		}
		switch value.Type {
		case bson.TypeEmbeddedDocument:
			f.addDocument(path, value.Document(), depth+1)
		case bson.TypeArray:
			items, err := value.Array().Values()
			if err != nil {
				continue
			}
			for _, item := range items {
				if item.Type == bson.TypeEmbeddedDocument {
					f.addDocument(path, item.Document(), depth+1)
				}
			}
		}
	}
}

func (f *fieldSet) list() []MongoField {
	out := make([]MongoField, 0, len(f.order))
	for _, path := range f.order {
		out = append(out, MongoField{Name: path, Types: f.types[path]})
	}
	return out
}

func without(names []string, skip ...string) []string {
	out := names[:0:0]
	for _, name := range names {
		keep := true
		for _, value := range skip {
			if name == value {
				keep = false
			}
		}
		if keep {
			out = append(out, name)
		}
	}
	return out
}
