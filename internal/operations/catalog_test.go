package operations

import "testing"

func TestCatalogIsClosed(t *testing.T) {
	for _, name := range []string{DockerSecretApply, DockerSecretDetach, DockerSecretVerify} {
		if !Known(name) {
			t.Fatalf("operação de segredo não reconhecida: %q", name)
		}
	}
	if Known("docker.secret.read") || Known("docker.secret.reveal") {
		t.Fatal("segredo não tem leitura de valor")
	}
	if !Known(HostMetricsRead) || !Known(DockerServiceList) || !Known(DockerContainerList) || !Known(DockerServiceRestart) || !Known(PostgresSchema) || !Known(PostgresQuery) {
		t.Fatal("operação do catálogo não foi reconhecida")
	}
	for _, name := range []string{MySQLPing, MySQLSchema, MySQLQuery, MySQLExecute, PostgresExecute} {
		if !Known(name) {
			t.Fatalf("operação MySQL do catálogo não reconhecida: %q", name)
		}
	}
	for _, name := range []string{MongoPing, MongoSchema, MongoQuery} {
		if !Known(name) {
			t.Fatalf("operação Mongo do catálogo não reconhecida: %q", name)
		}
	}
	for _, name := range []string{KafkaPing, KafkaSchema, KafkaConsume} {
		if !Known(name) {
			t.Fatalf("operação Kafka do catálogo não reconhecida: %q", name)
		}
	}
	for _, name := range []string{RedisScan, RedisGet, RedisInfo, RedisSet, RedisExpire, RedisDel} {
		if !Known(name) {
			t.Fatalf("operação Redis do catálogo não reconhecida: %q", name)
		}
	}
	for _, name := range []string{
		"shell.exec", "host.command.run", "",
		// Plano 11: comandos perigosos do Redis não têm nome no catálogo.
		"connector.redis.keys", "connector.redis.flushall", "connector.redis.flushdb",
		"connector.redis.eval", "connector.redis.config", "connector.redis.script",
		// connector.redis.command existe, mas só com a lista fechada de redis_command.go.
		"connector.redis.exec",
		// Escrita SQL só pela edição de células: nada de SQL livre de escrita.
		"connector.mysql.exec", "connector.mysql.write",
		// Plano 13: o Mongo só lê, sem comando livre.
		"connector.mongo.runCommand", "connector.mongo.eval", "connector.mongo.insert_one",
		"connector.mongo.update_one", "connector.mongo.delete", "connector.mongo.command", "connector.postgres.exec",
		// Plano 14: o Kafka só lê; produzir, criar tópico e resetar offset ficam fora.
		"connector.kafka.produce", "connector.kafka.peek", "connector.kafka.commit",
		"connector.kafka.create_topic", "connector.kafka.reset_offsets", "connector.kafka.delete_topic",
		"connector.postgres.write", "connector.postgres.sql",
	} {
		if Known(name) {
			t.Fatalf("operação fora do catálogo aceita: %q", name)
		}
	}
}
