package docker

import (
	"encoding/binary"
	"testing"
)

func frame(stream byte, text string) []byte {
	header := make([]byte, 8)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(text)))
	return append(header, text...)
}

func TestParseMultiplexedLogs(t *testing.T) {
	raw := append(frame(1, "2026-12-18T10:00:00.123Z iniciou\n"), frame(2, "2026-12-18T10:00:01Z erro feio\n")...)
	result := parseLogs(raw)
	if len(result.Lines) != 2 || result.Truncated {
		t.Fatalf("%+v", result)
	}
	if result.Lines[0].Text != "iniciou" || result.Lines[0].Stream != "stdout" || result.Lines[0].At == "" {
		t.Fatalf("%+v", result.Lines[0])
	}
	if result.Lines[1].Stream != "stderr" || result.Lines[1].Text != "erro feio" {
		t.Fatalf("%+v", result.Lines[1])
	}
}

func TestParseTTYLogs(t *testing.T) {
	result := parseLogs([]byte("2026-12-18T10:00:00Z a\r\nsem horario\n"))
	if len(result.Lines) != 2 || result.Lines[0].Text != "a" || result.Lines[1].At != "" {
		t.Fatalf("%+v", result)
	}
}

func TestLogTailIsCapped(t *testing.T) {
	if NormalizeLogOptions(LogOptions{Tail: 99999}).Tail != MaxLogTail {
		t.Fatal("sem teto")
	}
}

func TestDetailHidesSensitiveLabelsAndEnvValues(t *testing.T) {
	raw := map[string]any{
		"ID": "abc",
		"Spec": map[string]any{
			"Name":   "web",
			"Labels": map[string]any{"traefik.http.middlewares.a.basicauth.users": "admin:hash", "app": "web"},
			"Mode":   map[string]any{"Replicated": map[string]any{"Replicas": float64(2)}},
			"TaskTemplate": map[string]any{
				"ContainerSpec": map[string]any{"Image": "nginx:1@sha256:x", "Env": []any{"TOKEN=segredo"}},
				"Networks":      []any{map[string]any{"Target": "n1"}},
			},
		},
		"PreviousSpec": map[string]any{"TaskTemplate": map[string]any{"ContainerSpec": map[string]any{"Image": "nginx:0"}}},
	}
	tasks := []any{map[string]any{"ID": "t1", "NodeID": "n", "Status": map[string]any{"State": "running", "Timestamp": "2026-12-18T10:00:00Z"}}}
	detail := summarizeDetail(raw, tasks, map[string]string{"n": "vps"}, map[string]string{"n1": "rede"})
	if detail.Image != "nginx:1" || detail.PreviousImage != "nginx:0" || !detail.CanRollback {
		t.Fatalf("%+v", detail)
	}
	if detail.RunningReplicas != 1 || detail.Tasks[0].Node != "vps" || detail.Networks[0] != "rede" {
		t.Fatalf("%+v", detail)
	}
	if len(detail.EnvKeys) != 1 || detail.EnvKeys[0] != "TOKEN" {
		t.Fatalf("%v", detail.EnvKeys)
	}
	for _, label := range detail.Labels {
		if label.Key != "app" && (label.Value != "" || !label.Masked) {
			t.Fatalf("rótulo sensível vazou: %+v", label)
		}
	}
}

func TestSplitImageRef(t *testing.T) {
	for ref, want := range map[string][2]string{
		"debian:bookworm-slim":     {"debian", "bookworm-slim"},
		"alpine":                   {"alpine", "latest"},
		"registry:5000/app":        {"registry:5000/app", "latest"},
		"registry:5000/app:v1.2.3": {"registry:5000/app", "v1.2.3"},
	} {
		image, tag := splitImageRef(ref)
		if image != want[0] || tag != want[1] {
			t.Errorf("%s: veio %s %s", ref, image, tag)
		}
	}
}
