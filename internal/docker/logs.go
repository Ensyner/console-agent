package docker

import (
	"bytes"
	"encoding/binary"
	"strings"
	"time"
)

// LogOptions é o recorte pedido: últimas N linhas, a partir de um instante.
type LogOptions struct {
	Tail  int
	Since time.Time
}

// LogLine é uma linha do log, com o horário que o Docker gravou.
type LogLine struct {
	At     string `json:"at,omitempty"`
	Stream string `json:"stream"`
	Text   string `json:"text"`
}

// LogResult vai à API. Truncated avisa que o teto cortou o começo.
type LogResult struct {
	Lines     []LogLine `json:"lines"`
	Truncated bool      `json:"truncated"`
}

const (
	// DefaultLogTail e MaxLogTail limitam quantas linhas o Docker devolve.
	DefaultLogTail = 500
	MaxLogTail     = 5000
	// maxLogRead é o teto lido do socket; maxLogBytes, o que sai para a API.
	maxLogRead    = 8 << 20
	maxLogBytes   = 2 << 20
	maxLineLength = 4000
)

// NormalizeLogOptions aplica padrão e teto.
func NormalizeLogOptions(options LogOptions) LogOptions {
	if options.Tail <= 0 {
		options.Tail = DefaultLogTail
	}
	if options.Tail > MaxLogTail {
		options.Tail = MaxLogTail
	}
	return options
}

// parseLogs separa as linhas do corpo do Docker. Sem TTY, o corpo vem
// multiplexado (cabeçalho de 8 bytes por bloco: stream e tamanho); com TTY,
// é texto puro. As linhas vêm com timestamps=1.
func parseLogs(raw []byte) LogResult {
	result := LogResult{Lines: []LogLine{}}
	var lines []LogLine
	if multiplexed(raw) {
		buffers := map[string]*bytes.Buffer{"stdout": {}, "stderr": {}}
		for len(raw) >= 8 {
			stream := "stdout"
			if raw[0] == 2 {
				stream = "stderr"
			}
			size := int(binary.BigEndian.Uint32(raw[4:8]))
			raw = raw[8:]
			if size > len(raw) {
				size = len(raw)
			}
			buffers[stream].Write(raw[:size])
			raw = raw[size:]
			// Um bloco termina em quebra de linha quase sempre; fecha a linha
			// a cada bloco para manter a ordem entre stdout e stderr.
			lines = append(lines, splitLines(buffers[stream].String(), stream)...)
			buffers[stream].Reset()
		}
	} else {
		lines = splitLines(string(raw), "stdout")
	}
	total := 0
	start := len(lines)
	for start > 0 && total+len(lines[start-1].Text) <= maxLogBytes {
		total += len(lines[start-1].Text) + 40
		start--
	}
	result.Truncated = start > 0
	result.Lines = append(result.Lines, lines[start:]...)
	return result
}

func multiplexed(raw []byte) bool {
	return len(raw) >= 8 && raw[0] <= 2 && raw[1] == 0 && raw[2] == 0 && raw[3] == 0
}

func splitLines(text, stream string) []LogLine {
	text = strings.TrimRight(text, "\n")
	if text == "" {
		return nil
	}
	parts := strings.Split(text, "\n")
	out := make([]LogLine, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSuffix(part, "\r")
		line := LogLine{Stream: stream, Text: part}
		if stamp, rest, ok := strings.Cut(part, " "); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, stamp); err == nil {
				line.At = parsed.UTC().Format(time.RFC3339Nano)
				line.Text = rest
			}
		}
		line.Text = strings.ToValidUTF8(clip(line.Text, maxLineLength), "�")
		out = append(out, line)
	}
	return out
}
