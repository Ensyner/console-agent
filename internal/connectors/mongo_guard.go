package connectors

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Limites do plano 13.
const (
	MaxMongoTextLength = 20000
	MaxMongoDepth      = 64
	MaxMongoNameLength = 255
)

var (
	// ErrMongoForbidden é o operador ou estágio fora da leitura: escreve,
	// roda código no servidor ou espia outras sessões.
	ErrMongoForbidden = errors.New("operador ou estágio não permitido")
	ErrMongoBadJSON   = errors.New("JSON estendido inválido")
	ErrMongoTooDeep   = errors.New("documento aninhado demais")
	ErrMongoBadName   = errors.New("nome de banco ou coleção inválido")
	ErrMongoBadMode   = errors.New("modo deve ser find ou aggregate")
)

// mongoForbidden vale em qualquer nível do filtro, da projeção, do sort e do
// pipeline (dentro de $facet, $lookup.pipeline, $unionWith, $expr...):
// - $out e $merge gravam;
// - $function, $accumulator e $where rodam JavaScript no servidor;
// - $currentOp e $list*Sessions mostram operações de outras pessoas;
// - $planCacheStats e $listSampledQueries trazem consultas de outras sessões.
var mongoForbidden = map[string]struct{}{
	"$out":                {},
	"$merge":              {},
	"$function":           {},
	"$accumulator":        {},
	"$where":              {},
	"$currentOp":          {},
	"$listSessions":       {},
	"$listLocalSessions":  {},
	"$planCacheStats":     {},
	"$listSampledQueries": {},
}

// CheckMongoValue percorre o valor decodificado e recusa chave proibida.
// Strings não contam: "$where" como valor é só texto.
func CheckMongoValue(value any) error {
	return checkMongo(value, 0)
}

func checkMongo(value any, depth int) error {
	if depth > MaxMongoDepth {
		return ErrMongoTooDeep
	}
	switch typed := value.(type) {
	case bson.D:
		for _, element := range typed {
			if _, bad := mongoForbidden[element.Key]; bad {
				return fmt.Errorf("%w: %s", ErrMongoForbidden, element.Key)
			}
			if err := checkMongo(element.Value, depth+1); err != nil {
				return err
			}
		}
	case bson.A:
		for _, item := range typed {
			if err := checkMongo(item, depth+1); err != nil {
				return err
			}
		}
	case bson.M:
		for key, item := range typed {
			if _, bad := mongoForbidden[key]; bad {
				return fmt.Errorf("%w: %s", ErrMongoForbidden, key)
			}
			if err := checkMongo(item, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// ParseMongoDocument lê um documento em JSON estendido (canônico ou relaxado)
// mantendo a ordem das chaves. Texto vazio é documento vazio.
func ParseMongoDocument(text string) (bson.D, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return bson.D{}, nil
	}
	if err := checkMongoText(text); err != nil {
		return nil, err
	}
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(text), false, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMongoBadJSON, err)
	}
	if err := CheckMongoValue(doc); err != nil {
		return nil, err
	}
	return doc, nil
}

// ParseMongoPipeline lê uma lista de estágios. O texto vai dentro de um
// documento {"p": ...} porque o leitor de EJSON só decodifica documentos; se
// o texto tentar fechar o array e acrescentar chaves, sobra mais de uma chave
// e o pedido é recusado.
func ParseMongoPipeline(text string) (bson.A, error) {
	text = strings.TrimSpace(text)
	if !strings.HasPrefix(text, "[") {
		return nil, fmt.Errorf("%w: pipeline deve ser uma lista de estágios", ErrMongoBadJSON)
	}
	if err := checkMongoText(text); err != nil {
		return nil, err
	}
	var wrapper bson.D
	if err := bson.UnmarshalExtJSON([]byte(`{"p":`+text+`}`), false, &wrapper); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMongoBadJSON, err)
	}
	if len(wrapper) != 1 || wrapper[0].Key != "p" {
		return nil, fmt.Errorf("%w: pipeline deve ser uma lista de estágios", ErrMongoBadJSON)
	}
	stages, ok := wrapper[0].Value.(bson.A)
	if !ok {
		return nil, fmt.Errorf("%w: pipeline deve ser uma lista de estágios", ErrMongoBadJSON)
	}
	for _, stage := range stages {
		doc, ok := stage.(bson.D)
		if !ok || len(doc) != 1 {
			return nil, fmt.Errorf("%w: cada estágio é um documento com uma chave", ErrMongoBadJSON)
		}
	}
	if err := CheckMongoValue(stages); err != nil {
		return nil, err
	}
	return stages, nil
}

func checkMongoText(text string) error {
	if len(text) > MaxMongoTextLength || strings.ContainsRune(text, 0) || !utf8.ValidString(text) {
		return ErrBadQuery
	}
	return nil
}

// CheckMongoName aceita nome de banco ou coleção sem nulo, sem começar por $
// e, no banco, sem os caracteres que o Mongo proíbe.
func CheckMongoName(name string, database bool) error {
	if name == "" || len(name) > MaxMongoNameLength || !utf8.ValidString(name) ||
		strings.ContainsRune(name, 0) || strings.HasPrefix(name, "$") {
		return ErrMongoBadName
	}
	if database && strings.ContainsAny(name, `/\. "$*<>:|?`) {
		return ErrMongoBadName
	}
	return nil
}
