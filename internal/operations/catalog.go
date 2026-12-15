package operations

const (
	HostMetricsRead      = "host.metrics.read"
	DockerServiceList    = "docker.service.list"
	DockerContainerList  = "docker.container.list"
	DockerServiceRestart = "docker.service.restart"
	PostgresPing         = "connector.postgres.ping"
	PostgresSchema       = "connector.postgres.schema"
	PostgresQuery        = "connector.postgres.query"
	RedisPing            = "connector.redis.ping"
)

var catalog = map[string]struct{}{
	HostMetricsRead:      {},
	DockerServiceList:    {},
	DockerContainerList:  {},
	DockerServiceRestart: {},
	PostgresPing:         {},
	PostgresSchema:       {},
	PostgresQuery:        {},
	RedisPing:            {},
}

func Known(name string) bool {
	_, ok := catalog[name]
	return ok
}
