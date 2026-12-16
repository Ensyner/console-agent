package operations

import "testing"

func TestCatalogIsClosed(t *testing.T) {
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
		"connector.redis.command", "connector.redis.exec",
		// Escrita SQL só pela edição de células: nada de SQL livre de escrita.
		"connector.mysql.exec", "connector.mysql.write",
		// Plano 13: o Mongo só lê, sem comando livre.
		"connector.mongo.runCommand", "connector.mongo.eval", "connector.mongo.insert_one",
		"connector.mongo.update_one", "connector.mongo.delete", "connector.mongo.command", "connector.postgres.exec",
		"connector.postgres.write", "connector.postgres.sql",
	} {
		if Known(name) {
			t.Fatalf("operação fora do catálogo aceita: %q", name)
		}
	}
}
