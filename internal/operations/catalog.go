package operations

const (
	HostMetricsRead      = "host.metrics.read"
	DockerServiceList    = "docker.service.list"
	DockerContainerList  = "docker.container.list"
	DockerServiceRestart = "docker.service.restart"
	PostgresPing         = "connector.postgres.ping"
	PostgresSchema       = "connector.postgres.schema"
	PostgresQuery        = "connector.postgres.query"
	MySQLPing            = "connector.mysql.ping"
	MySQLSchema          = "connector.mysql.schema"
	MySQLQuery           = "connector.mysql.query"
	RedisPing            = "connector.redis.ping"
	RedisScan            = "connector.redis.scan"
	RedisGet             = "connector.redis.get"
	RedisInfo            = "connector.redis.info"
	RedisSet             = "connector.redis.set"
	RedisExpire          = "connector.redis.expire"
	RedisDel             = "connector.redis.del"
)

var catalog = map[string]struct{}{
	HostMetricsRead:      {},
	DockerServiceList:    {},
	DockerContainerList:  {},
	DockerServiceRestart: {},
	PostgresPing:         {},
	PostgresSchema:       {},
	PostgresQuery:        {},
	MySQLPing:            {},
	MySQLSchema:          {},
	MySQLQuery:           {},
	RedisPing:            {},
	RedisScan:            {},
	RedisGet:             {},
	RedisInfo:            {},
	RedisSet:             {},
	RedisExpire:          {},
	RedisDel:             {},
}

func Known(name string) bool {
	_, ok := catalog[name]
	return ok
}
