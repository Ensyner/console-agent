package operations

import (
	"context"
	"strings"
	"time"

	"console/agent/internal/connectors"
	"console/agent/internal/host"
	"console/agent/internal/swarm"
)

type Docker interface {
	ListServices(ctx context.Context) (any, error)
	ListContainers(ctx context.Context) (any, error)
	RestartService(ctx context.Context, name string) error
}

type Outcome struct {
	Status string `json:"status"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// ExpiredMessage é o erro devolvido quando o pedido chega depois do prazo.
const ExpiredMessage = "prazo vencido; operação não executada"

// Overdue diz se o prazo já passou. Prazo zero (API antiga) nunca vence.
func Overdue(deadline, now time.Time) bool {
	return !deadline.IsZero() && !now.Before(deadline)
}

// Expired é o desfecho de um pedido vencido: nada é executado.
func Expired() Outcome {
	return failed(ExpiredMessage)
}

func Execute(ctx context.Context, name string, input map[string]any, snapshot host.Snapshot, engine Docker) Outcome {
	if !Known(name) {
		return failed("operação fora do catálogo")
	}
	switch name {
	case HostMetricsRead:
		return Outcome{Status: "completed", Result: metrics(snapshot)}
	case DockerServiceList:
		return fromDocker(engine, func() (any, error) { return engine.ListServices(ctx) })
	case DockerContainerList:
		return fromDocker(engine, func() (any, error) { return engine.ListContainers(ctx) })
	case PostgresPing:
		return pingConnector(ctx, "postgres", input)
	case RedisPing:
		return pingConnector(ctx, "redis", input)
	case MySQLPing:
		return pingConnector(ctx, "mysql", input)
	case MongoPing:
		return pingConnector(ctx, "mongo", input)
	case MongoSchema:
		return mongoSchema(ctx, input)
	case MongoQuery:
		return mongoQuery(ctx, input)
	case KafkaPing:
		return pingConnector(ctx, "kafka", input)
	case KafkaSchema:
		return kafkaSchema(ctx, input)
	case KafkaConsume:
		return kafkaConsume(ctx, input)
	case PostgresSchema:
		return sqlSchema(ctx, "postgres", input, connectors.SchemaPostgres)
	case MySQLSchema:
		return sqlSchema(ctx, "mysql", input, connectors.SchemaMySQL)
	case PostgresQuery:
		return sqlQuery(ctx, "postgres", input, connectors.QueryPostgres)
	case MySQLQuery:
		return sqlQuery(ctx, "mysql", input, connectors.QueryMySQL)
	case PostgresExecute:
		return sqlEdit(ctx, "postgres", input, connectors.EditPostgres)
	case MySQLExecute:
		return sqlEdit(ctx, "mysql", input, connectors.EditMySQL)
	case RedisScan, RedisGet, RedisInfo, RedisSet, RedisExpire, RedisDel, RedisApply, RedisCommand:
		return redisOperation(ctx, name, input)
	case DockerServiceInspect, DockerServiceLogs, DockerServiceScale, DockerServiceImage,
		DockerServiceRollback, DockerContainerLogs, DockerContainerStart, DockerContainerStop,
		DockerContainerRestart:
		return dockerAction(ctx, name, input, engine)
	case DockerSecretApply, DockerSecretDetach, DockerSecretVerify, DockerSecretCapture:
		return swarmOperation(ctx, name, input, engine)
	case TerminalSessionOpen:
		// Precisa do endereço e da credencial: quem executa é o ciclo (core).
		return failed("terminal indisponível neste agente")
	case DockerServiceRestart:
		serviceName, _ := input["service"].(string)
		if engine == nil {
			return failed("socket do Docker não encontrado")
		}
		if err := engine.RestartService(ctx, serviceName); err != nil {
			return failed(err.Error())
		}
		return Outcome{Status: "completed", Result: map[string]string{"service": serviceName}}
	default:
		return failed("operação fora do catálogo")
	}
}

// ConnectorPrefix marca as operações cujo resultado não vai para o disco.
const ConnectorPrefix = "connector."

// IsConnector diz se o resultado deve ficar fora do disco (ledger). Log de
// service ou container também: pode ter dado da aplicação.
func IsConnector(name string) bool {
	// A captura leva valores de variáveis: nunca vai para o disco do agente.
	return strings.HasPrefix(name, ConnectorPrefix) || name == DockerServiceLogs || name == DockerContainerLogs ||
		name == DockerSecretCapture
}

// pingConnector conecta no alvo da operação. O erro sai sem alvo nem segredo.
func pingConnector(ctx context.Context, kind string, input map[string]any) Outcome {
	target, err := connectors.ParseTarget(input, kind)
	if err != nil {
		return failed(err.Error())
	}
	result, err := connectors.Ping(ctx, target)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// sqlSchema lê a árvore do banco numa transação só leitura.
func sqlSchema(ctx context.Context, kind string, input map[string]any,
	read func(context.Context, connectors.Target) (connectors.SchemaResult, error)) Outcome {
	target, err := connectors.ParseTarget(input, kind)
	if err != nil {
		return failed(err.Error())
	}
	result, err := read(ctx, target)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// sqlQuery roda uma instrução de leitura (planos 10 e 12).
func sqlQuery(ctx context.Context, kind string, input map[string]any,
	run func(context.Context, connectors.Target, connectors.QueryRequest) (connectors.QueryResult, error)) Outcome {
	target, err := connectors.ParseTarget(input, kind)
	if err != nil {
		return failed(err.Error())
	}
	request, err := connectors.ParseQuery(input)
	if err != nil {
		return failed(err.Error())
	}
	result, err := run(ctx, target, request)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// mongoSchema lê bancos, coleções, índices e a amostra de campos (plano 13).
func mongoSchema(ctx context.Context, input map[string]any) Outcome {
	target, err := connectors.ParseTarget(input, "mongo")
	if err != nil {
		return failed(err.Error())
	}
	result, err := connectors.SchemaMongo(ctx, target)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// mongoQuery roda find ou aggregate de leitura (plano 13).
func mongoQuery(ctx context.Context, input map[string]any) Outcome {
	target, err := connectors.ParseTarget(input, "mongo")
	if err != nil {
		return failed(err.Error())
	}
	request, err := connectors.ParseMongoQuery(input, target)
	if err != nil {
		return failed(err.Error())
	}
	result, err := connectors.QueryMongo(ctx, target, request)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// kafkaSchema lê tópicos e grupos com lag (plano 14).
func kafkaSchema(ctx context.Context, input map[string]any) Outcome {
	target, err := connectors.ParseTarget(input, "kafka")
	if err != nil {
		return failed(err.Error())
	}
	result, err := connectors.SchemaKafka(ctx, target)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// kafkaConsume lê mensagens de um tópico sem grupo e sem commit (plano 14).
func kafkaConsume(ctx context.Context, input map[string]any) Outcome {
	target, err := connectors.ParseTarget(input, "kafka")
	if err != nil {
		return failed(err.Error())
	}
	request, err := connectors.ParseKafkaConsume(input)
	if err != nil {
		return failed(err.Error())
	}
	result, err := connectors.ConsumeKafka(ctx, target, request)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

// sqlEdit aplica edições de células: UPDATEs parametrizados por chave
// primária, numa transação só. A API já checou permissão e escrita ligada.
func sqlEdit(ctx context.Context, kind string, input map[string]any,
	run func(context.Context, connectors.Target, connectors.EditRequest) (connectors.EditResult, error)) Outcome {
	target, err := connectors.ParseTarget(input, kind)
	if err != nil {
		return failed(err.Error())
	}
	request, err := connectors.ParseEdits(input)
	if err != nil {
		return failed(err.Error())
	}
	result, err := run(ctx, target, request)
	if err != nil {
		return failed(connectors.Scrub(err, target))
	}
	return Outcome{Status: "completed", Result: result}
}

func metrics(snapshot host.Snapshot) map[string]any {
	body := map[string]any{
		"cpuCount":        snapshot.CPUCount,
		"collectedAt":     snapshot.CollectedAt,
		"memoryUsedRatio": nil,
		"diskUsedRatio":   nil,
	}
	if snapshot.MemoryKnown {
		body["memoryUsedRatio"] = snapshot.MemoryUsedRatio
	}
	if snapshot.DiskKnown {
		body["diskUsedRatio"] = snapshot.DiskUsedRatio
	}
	return body
}

func fromDocker(engine Docker, read func() (any, error)) Outcome {
	if engine == nil {
		return failed("socket do Docker não encontrado")
	}
	value, err := read()
	if err != nil {
		return failed(err.Error())
	}
	return Outcome{Status: "completed", Result: value}
}

func failed(message string) Outcome {
	return Outcome{Status: "failed", Error: message}
}

// swarmOperation entrega, tira ou confere segredos de aplicação (plano 17).
func swarmOperation(ctx context.Context, name string, input map[string]any, engine Docker) Outcome {
	swarmEngine, ok := engine.(swarm.Engine)
	if !ok || engine == nil {
		return failed("socket do Docker não encontrado")
	}
	switch name {
	case DockerSecretApply:
		return applySecrets(ctx, swarmEngine, input)
	case DockerSecretDetach:
		return detachSecrets(ctx, swarmEngine, input)
	case DockerSecretCapture:
		return captureEnv(ctx, swarmEngine, input)
	default:
		return verifySecrets(ctx, swarmEngine, input)
	}
}
