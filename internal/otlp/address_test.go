package otlp

import (
	"net/netip"
	"testing"
)

func ifc(name string, up bool, cidrs ...string) Iface {
	item := Iface{Name: name, Up: up}
	for _, c := range cidrs {
		item.Addrs = append(item.Addrs, netip.MustParsePrefix(c))
	}
	return item
}

// Interfaces da VPS de infra medidas em 2026-12-15.
var infra = []Iface{
	ifc("lo", true, "127.0.0.1/8"),
	ifc("eth0", true, "167.233.86.111/32", "2a01:4f8::1/64"),
	ifc("docker0", true, "172.30.0.1/24"),
	ifc("docker_gwbridge", true, "172.30.1.1/24"),
	ifc("enp7s0", true, "10.0.0.2/32"),
}

func TestPickPrivateIgnoraBridgesEPublico(t *testing.T) {
	addr, ok := PickPrivate(infra)
	if !ok || addr.String() != "10.0.0.2" {
		t.Fatalf("esperava 10.0.0.2, veio %v %v", addr, ok)
	}
}

func TestPickPrivateSemRedePrivada(t *testing.T) {
	if _, ok := PickPrivate([]Iface{ifc("eth0", true, "167.233.86.111/32"), ifc("docker0", true, "172.17.0.1/16")}); ok {
		t.Fatal("bridge do Docker não é a rede privada da VPS")
	}
	if _, ok := PickPrivate([]Iface{ifc("enp7s0", false, "10.0.0.2/32")}); ok {
		t.Fatal("interface desligada não conta")
	}
}

func TestResolveListen(t *testing.T) {
	cases := []struct {
		raw, want string
		ok        bool
	}{
		{"", "10.0.0.2:4318", true},
		{"auto", "10.0.0.2:4318", true},
		{"10.0.0.2:4319", "10.0.0.2:4319", true},
		{"192.168.1.5", "192.168.1.5:4318", true},
		{"167.233.86.111:4318", "", false},
		{"0.0.0.0:4318", "", false},
		{"127.0.0.1:4318", "", false},
		{"[::]:4318", "", false},
	}
	for _, c := range cases {
		got, err := ResolveListen(c.raw, infra)
		if c.ok && (err != nil || got != c.want) {
			t.Errorf("%q: esperava %s, veio %s %v", c.raw, c.want, got, err)
		}
		if !c.ok && err == nil {
			t.Errorf("%q: deveria recusar, veio %s", c.raw, got)
		}
	}
}
