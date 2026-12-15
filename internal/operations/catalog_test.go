package operations

import "testing"

func TestCatalogIsClosed(t *testing.T) {
	if !Known(HostMetricsRead) || !Known(DockerServiceList) || !Known(DockerContainerList) || !Known(DockerServiceRestart) || !Known(PostgresSchema) || !Known(PostgresQuery) {
		t.Fatal("operação do catálogo não foi reconhecida")
	}
	for _, name := range []string{"shell.exec", "host.command.run", ""} {
		if Known(name) {
			t.Fatalf("operação fora do catálogo aceita: %q", name)
		}
	}
}
