package terminal

import "testing"

const validSession = "0f8fad5b-d9cb-469f-a165-70867728950e"

func TestParseRequest(t *testing.T) {
	ok, err := ParseRequest(map[string]any{"sessionId": validSession, "token": "t", "service": "prod_api"})
	if err != nil || ok.Service != "prod_api" {
		t.Fatalf("esperava válido, veio %v %v", ok, err)
	}
	host, err := ParseRequest(map[string]any{"sessionId": validSession, "token": "t", "host": true, "container": "x"})
	if err != nil || !host.Host || host.Container != "" {
		t.Fatalf("esperava host, veio %v %v", host, err)
	}
	cases := []map[string]any{
		{"sessionId": "x", "token": "t", "container": "abc"},
		{"sessionId": validSession, "container": "abc"},
		{"sessionId": validSession, "token": "t"},
		{"sessionId": validSession, "token": "t", "container": "../etc"},
		{"sessionId": validSession, "token": "t", "container": "a b"},
	}
	for _, input := range cases {
		if _, err := ParseRequest(input); err == nil {
			t.Errorf("esperava erro para %v", input)
		}
	}
}

func TestSocketURL(t *testing.T) {
	got, err := SocketURL("https://api-console.ensyner.com/", validSession)
	if err != nil || got != "wss://api-console.ensyner.com/terminal/agent?session="+validSession {
		t.Fatalf("veio %q %v", got, err)
	}
	got, _ = SocketURL("http://localhost:3001", "s")
	if got != "ws://localhost:3001/terminal/agent?session=s" {
		t.Fatalf("veio %q", got)
	}
	if _, err := SocketURL("ftp://x", "s"); err == nil {
		t.Fatal("esperava erro")
	}
}
