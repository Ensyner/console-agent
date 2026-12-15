// Package otlp é o receptor OTLP/HTTP do agente (plano 15, ADR-007): as apps
// da conta mandam traces para o IP privado da VPS, e o agente repassa à
// ingestão do console com a própria credencial.
package otlp

import (
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// DefaultPort é a porta padrão do OTLP/HTTP.
const DefaultPort = "4318"

// Interfaces de bridge e de container: têm IP privado, mas não são a rede da VPS.
var virtualPrefixes = []string{"docker", "br-", "veth", "virbr", "cni", "flannel", "cali", "vxlan", "tun", "tap", "wg", "lo"}

var (
	rfc1918 = []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"),
		netip.MustParsePrefix("192.168.0.0/16"),
		netip.MustParsePrefix("172.16.0.0/12"),
	}
)

// IsPrivate diz se o endereço é de rede privada (RFC 1918). Loopback não conta:
// container não alcança o loopback do host.
func IsPrivate(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.Is4() {
		return false
	}
	for _, p := range rfc1918 {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// Iface é o mínimo de uma interface de rede, para testar sem o sistema.
type Iface struct {
	Name  string
	Up    bool
	Addrs []netip.Prefix
}

// PickPrivate escolhe o IP privado da VPS: ignora bridges e prefere 10/8,
// depois 192.168/16, depois 172.16/12.
func PickPrivate(ifaces []Iface) (netip.Addr, bool) {
	for _, want := range rfc1918 {
		for _, iface := range ifaces {
			if !iface.Up || isVirtual(iface.Name) {
				continue
			}
			for _, prefix := range iface.Addrs {
				addr := prefix.Addr().Unmap()
				if addr.Is4() && want.Contains(addr) {
					return addr, true
				}
			}
		}
	}
	return netip.Addr{}, false
}

func isVirtual(name string) bool {
	for _, prefix := range virtualPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// SystemInterfaces lê as interfaces da máquina.
func SystemInterfaces() ([]Iface, error) {
	list, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	out := make([]Iface, 0, len(list))
	for _, iface := range list {
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		item := Iface{Name: iface.Name, Up: iface.Flags&net.FlagUp != 0}
		for _, a := range addrs {
			if prefix, err := netip.ParsePrefix(a.String()); err == nil {
				item.Addrs = append(item.Addrs, prefix)
			}
		}
		out = append(out, item)
	}
	return out, nil
}

// ResolveListen transforma OTLP_LISTEN em endereço: vazio ou "auto" usa o IP
// privado detectado; um endereço explícito precisa ser privado. Nunca IP público.
func ResolveListen(raw string, ifaces []Iface) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "auto" {
		addr, ok := PickPrivate(ifaces)
		if !ok {
			return "", fmt.Errorf("nenhum IP privado (10/8, 192.168/16, 172.16/12) nesta VPS")
		}
		return net.JoinHostPort(addr.String(), DefaultPort), nil
	}
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		host, port = raw, DefaultPort
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || !IsPrivate(addr) {
		return "", fmt.Errorf("OTLP_LISTEN precisa ser um IP privado: %q", raw)
	}
	return net.JoinHostPort(addr.String(), port), nil
}
