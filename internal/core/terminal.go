package core

import (
	"console/agent/internal/enrollment"
	"console/agent/internal/operations"
	"console/agent/internal/terminal"
)

// openTerminal abre o shell pedido e devolve logo; a sessão segue sozinha.
func (r Runner) openTerminal(input map[string]any) operations.Outcome {
	engine, ok := r.engine.(terminal.Docker)
	if !ok || r.engine == nil {
		return operations.Outcome{Status: "failed", Error: "socket do Docker não encontrado"}
	}
	request, err := terminal.ParseRequest(input)
	if err != nil {
		return operations.Outcome{Status: "failed", Error: err.Error()}
	}
	if request.Host && r.config.HostShellDisabled {
		return operations.Outcome{Status: "failed", Error: "terminal da máquina desligado neste agente (HOST_SHELL=off)"}
	}
	loaded, err := enrollment.Load(r.config.DataDir)
	if err != nil {
		return operations.Outcome{Status: "failed", Error: "agente sem identidade"}
	}
	result, err := terminal.Open(engine, r.config.ControlPlaneURL, loaded.Credential, request)
	if err != nil {
		r.logger.Printf("terminal %s não abriu: %v", request.SessionID, err)
		return operations.Outcome{Status: "failed", Error: err.Error()}
	}
	r.logger.Printf("terminal %s aberto", request.SessionID)
	return operations.Outcome{Status: "completed", Result: result}
}
