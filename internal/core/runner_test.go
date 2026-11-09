package core

import (
	"bytes"
	"context"
	"log"
	"testing"
	"time"

	"control/agent/internal/config"
	"control/agent/internal/host"
)

func TestRunStopsWhenContextIsCanceled(t *testing.T) {
	var output bytes.Buffer
	runner := Runner{
		config: config.Config{
			ControlPlaneURL:   "http://localhost:3001",
			DataDir:           t.TempDir(),
			HeartbeatInterval: time.Hour,
		},
		logger: log.New(&output, "", 0),
		collect: func(string) host.Snapshot {
			return host.Snapshot{CPUCount: 2, CollectedAt: time.Now().UTC()}
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := runner.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(output.Bytes(), []byte("identidade=ausente")) {
		t.Fatalf("log: %s", output.String())
	}
}
