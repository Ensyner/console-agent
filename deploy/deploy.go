// Package deploy guarda os arquivos de instalação na VPS, embutidos para que o
// script de instalação e os testes usem exatamente o que está no repositório.
package deploy

import _ "embed"

//go:embed systemd/console-agent.service
var SystemdUnit string

//go:embed systemd/agent.env.example
var EnvExample string

//go:embed install.sh
var InstallScript string
