package connectors

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func input(kind string) map[string]any {
	return map[string]any{
		"connectionId": "c-1",
		"connection": map[string]any{
			"kind": kind, "host": "10.0.0.2", "port": float64(5432),
			"database": "app", "username": "leitor", "tls": false,
		},
		"secret": "S3nh4-secreta",
	}
}

func TestParseTarget(t *testing.T) {
	target, err := ParseTarget(input("postgres"), "postgres")
	if err != nil {
		t.Fatal(err)
	}
	if target.Address() != "10.0.0.2:5432" || target.Secret != "S3nh4-secreta" {
		t.Fatalf("alvo errado: %+v", target.Address())
	}
	if _, err := ParseTarget(input("redis"), "postgres"); !errors.Is(err, ErrBadTarget) {
		t.Fatal("tipo diferente do nome da operação deveria falhar")
	}
	if _, err := ParseTarget(map[string]any{}, "postgres"); !errors.Is(err, ErrBadTarget) {
		t.Fatal("sem connection deveria falhar")
	}
}

func TestScrubRemovesTargetAndSecret(t *testing.T) {
	target, _ := ParseTarget(input("postgres"), "postgres")
	err := errors.New(`failed to connect to user=leitor host=10.0.0.2 port 5432: password "S3nh4-secreta" rejected (10.0.0.2:5432)`)
	message := Scrub(err, target)
	for _, leaked := range []string{"S3nh4-secreta", "10.0.0.2", "leitor"} {
		if strings.Contains(message, leaked) {
			t.Fatalf("vazou %q em %q", leaked, message)
		}
	}
}

func TestPingUnknownKindDoesNotDial(t *testing.T) {
	if _, err := Ping(context.Background(), Target{Kind: "mysql", Host: "x", Port: 1}); err == nil {
		t.Fatal("tipo sem adaptador deveria falhar")
	}
}

func TestPingRefusedConnectionFails(t *testing.T) {
	target := Target{Kind: "redis", Host: "127.0.0.1", Port: 1}
	if _, err := Ping(context.Background(), target); err == nil {
		t.Fatal("porta fechada deveria falhar")
	}
}
