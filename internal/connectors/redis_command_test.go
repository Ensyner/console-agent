package connectors

import (
	"errors"
	"testing"
)

func TestParseCommandList(t *testing.T) {
	cases := []struct {
		args  []any
		write bool
		want  error
	}{
		{[]any{"HGETALL", "sessao:1"}, false, nil},
		{[]any{"memory", "usage", "k"}, false, nil},
		{[]any{"memory", "doctor"}, false, ErrCommandDenied},
		{[]any{"object"}, false, ErrCommandDenied},
		{[]any{"KEYS", "*"}, false, ErrCommandDenied},
		{[]any{"flushall"}, true, ErrCommandDenied},
		{[]any{"eval", "return 1", "0"}, true, ErrCommandDenied},
		{[]any{"config", "get", "*"}, true, ErrCommandDenied},
		{[]any{"set", "k", "v"}, false, ErrCommandWrite},
		{[]any{"set", "k", "v"}, true, nil},
		{[]any{}, false, ErrBadCommand},
		{[]any{"get", 1}, false, ErrBadCommand},
	}
	for _, c := range cases {
		_, err := ParseCommand(map[string]any{"args": c.args, "write": c.write})
		if !errors.Is(err, c.want) {
			t.Errorf("%v write=%v: got %v, want %v", c.args, c.write, err, c.want)
		}
	}
}

func TestFormatReply(t *testing.T) {
	got := formatReply(map[any]any{"b": "2", "a": int64(1)})
	if got.Kind != "map" || len(got.Items) != 4 || got.Items[0] != "a" || got.Items[1] != "1" {
		t.Fatalf("map: %+v", got)
	}
	got = formatReply([]any{"x", []any{"y", int64(2)}, nil})
	if got.Kind != "array" || got.Items[1] != `["y",2]` || got.Items[2] != "(nil)" {
		t.Fatalf("array: %+v", got)
	}
	got = formatReply(int64(7))
	if got.Kind != "integer" || *got.Value != "7" {
		t.Fatalf("int: %+v", got)
	}
}
