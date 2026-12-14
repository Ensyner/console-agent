package operations

const (
	HostMetricsRead      = "host.metrics.read"
	DockerServiceList    = "docker.service.list"
	DockerContainerList  = "docker.container.list"
	DockerServiceRestart = "docker.service.restart"
	PostgresPing         = "connector.postgres.ping"
	RedisPing            = "connector.redis.ping"
)

var catalog = map[string]struct{}{
	HostMetricsRead:      {},
	DockerServiceList:    {},
	DockerContainerList:  {},
	DockerServiceRestart: {},
	PostgresPing:         {},
	RedisPing:            {},
}

func Known(name string) bool {
	_, ok := catalog[name]
	return ok
}
