package operations

const (
	HostMetricsRead      = "host.metrics.read"
	DockerServiceList    = "docker.service.list"
	DockerServiceRestart = "docker.service.restart"
)

var catalog = map[string]struct{}{
	HostMetricsRead:      {},
	DockerServiceList:    {},
	DockerServiceRestart: {},
}

func Known(name string) bool {
	_, ok := catalog[name]
	return ok
}
