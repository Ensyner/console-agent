package deploy

import (
	"strings"
	"testing"
)

func TestSystemdUnitRunsUnprivileged(t *testing.T) {
	for _, line := range []string{
		"User=console-agent",
		"EnvironmentFile=/etc/console-agent/agent.env",
		"Environment=AGENT_DATA_DIR=/var/lib/console-agent",
		"ExecStart=/usr/local/bin/console-agent",
		"Restart=always",
		"RestartPreventExitStatus=78",
		"StateDirectory=console-agent",
		"StateDirectoryMode=0700",
		"NoNewPrivileges=yes",
		"CapabilityBoundingSet=",
		"ProtectSystem=strict",
		"ProtectHome=yes",
		"RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6 AF_NETLINK",
	} {
		if !hasLine(SystemdUnit, line) {
			t.Errorf("unit sem %q", line)
		}
	}
	for _, forbidden := range []string{"User=root", "ListenStream", "ExecStartPre=+"} {
		if strings.Contains(SystemdUnit, forbidden) {
			t.Errorf("unit não pode ter %q", forbidden)
		}
	}
}

func TestEnvExampleHasNoSecret(t *testing.T) {
	if !hasLine(EnvExample, "ENROLLMENT_TOKEN=") {
		t.Fatal("exemplo deve deixar o token vazio")
	}
	if strings.Contains(EnvExample, "AGENT_DATA_DIR") {
		t.Fatal("o diretório de dados vem da unit, não do arquivo de env")
	}
}

func hasLine(text, want string) bool {
	for _, line := range strings.Split(text, "\n") {
		if strings.TrimSpace(line) == want {
			return true
		}
	}
	return false
}

func TestInstallScriptVerifiesAndCleansToken(t *testing.T) {
	for _, want := range []string{
		"set -eu",
		"sha256sum -c",
		"print-unit",
		"umask 077",
		"s/^ENROLLMENT_TOKEN=.*/ENROLLMENT_TOKEN=/",
		"SupplementaryGroups=docker",
	} {
		if !strings.Contains(InstallScript, want) {
			t.Errorf("install.sh sem %q", want)
		}
	}
	if strings.Contains(InstallScript, "curl -k") || strings.Contains(InstallScript, "--insecure") {
		t.Error("install.sh não pode desligar o TLS")
	}
}
