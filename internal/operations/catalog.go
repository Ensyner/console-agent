package operations

const (
	HostMetricsRead        = "host.metrics.read"
	DockerServiceList      = "docker.service.list"
	DockerContainerList    = "docker.container.list"
	DockerServiceRestart   = "docker.service.restart"
	DockerServiceInspect   = "docker.service.inspect"
	DockerServiceLogs      = "docker.service.logs"
	DockerServiceScale     = "docker.service.scale"
	DockerServiceImage     = "docker.service.update_image"
	DockerServiceRollback  = "docker.service.rollback"
	DockerContainerLogs    = "docker.container.logs"
	DockerContainerStart   = "docker.container.start"
	DockerContainerStop    = "docker.container.stop"
	DockerContainerRestart = "docker.container.restart"
	DockerSecretApply      = "docker.secret.apply"
	DockerSecretDetach     = "docker.secret.detach"
	DockerSecretVerify     = "docker.secret.verify"
	DockerSecretCapture    = "docker.secret.capture"
	TerminalSessionOpen    = "terminal.session.open"
	PostgresPing           = "connector.postgres.ping"
	PostgresSchema         = "connector.postgres.schema"
	PostgresQuery          = "connector.postgres.query"
	PostgresExecute        = "connector.postgres.execute"
	MySQLPing              = "connector.mysql.ping"
	MySQLSchema            = "connector.mysql.schema"
	MySQLQuery             = "connector.mysql.query"
	MySQLExecute           = "connector.mysql.execute"
	MongoPing              = "connector.mongo.ping"
	MongoSchema            = "connector.mongo.schema"
	MongoQuery             = "connector.mongo.query"
	KafkaPing              = "connector.kafka.ping"
	KafkaSchema            = "connector.kafka.schema"
	KafkaConsume           = "connector.kafka.consume"
	RedisPing              = "connector.redis.ping"
	RedisScan              = "connector.redis.scan"
	RedisGet               = "connector.redis.get"
	RedisInfo              = "connector.redis.info"
	RedisSet               = "connector.redis.set"
	RedisExpire            = "connector.redis.expire"
	RedisDel               = "connector.redis.del"
	RedisApply             = "connector.redis.apply"
	RedisCommand           = "connector.redis.command"
)

var catalog = map[string]struct{}{
	HostMetricsRead:        {},
	DockerServiceList:      {},
	DockerContainerList:    {},
	DockerServiceRestart:   {},
	DockerServiceInspect:   {},
	DockerServiceLogs:      {},
	DockerServiceScale:     {},
	DockerServiceImage:     {},
	DockerServiceRollback:  {},
	DockerContainerLogs:    {},
	DockerContainerStart:   {},
	DockerContainerStop:    {},
	DockerContainerRestart: {},
	DockerSecretApply:      {},
	DockerSecretDetach:     {},
	DockerSecretVerify:     {},
	DockerSecretCapture:    {},
	TerminalSessionOpen:    {},
	PostgresPing:           {},
	PostgresSchema:         {},
	PostgresQuery:          {},
	PostgresExecute:        {},
	MySQLPing:              {},
	MySQLSchema:            {},
	MySQLQuery:             {},
	MySQLExecute:           {},
	MongoPing:              {},
	MongoSchema:            {},
	MongoQuery:             {},
	KafkaPing:              {},
	KafkaSchema:            {},
	KafkaConsume:           {},
	RedisPing:              {},
	RedisScan:              {},
	RedisGet:               {},
	RedisInfo:              {},
	RedisSet:               {},
	RedisExpire:            {},
	RedisDel:               {},
	RedisApply:             {},
	RedisCommand:           {},
}

func Known(name string) bool {
	_, ok := catalog[name]
	return ok
}
