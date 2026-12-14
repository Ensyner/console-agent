package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"console/agent/deploy"
	"console/agent/internal/config"
	"console/agent/internal/core"
	"console/agent/internal/enrollment"
)

// exitConfig (EX_CONFIG) diz ao systemd que reiniciar não adianta: a unit usa
// RestartPreventExitStatus=78.
const exitConfig = 78

func main() {
	if len(os.Args) == 2 {
		switch os.Args[1] {
		case "--version", "version":
			fmt.Println(core.Version)
			return
		case "print-unit":
			// O script de instalação grava a unit da mesma versão do binário.
			fmt.Print(deploy.SystemdUnit)
			return
		}
	}
	logger := newLogger()
	code, err := run(logger)
	if err != nil {
		logger.Print(err)
	}
	os.Exit(code)
}

// Sob o systemd o journal já carimba a hora; fora dele o log leva data e hora.
func newLogger() *log.Logger {
	flags := log.LstdFlags
	if os.Getenv("JOURNAL_STREAM") != "" {
		flags = 0
	}
	return log.New(os.Stdout, "", flags)
}

func run(logger *log.Logger) (int, error) {
	cfg, err := config.Load()
	if err != nil {
		return exitConfig, fmt.Errorf("configuração: %w", err)
	}
	if cfg.EnrollmentToken == "" && !enrollment.HasIdentity(cfg.DataDir) {
		return exitConfig, errors.New("configuração: sem identidade em AGENT_DATA_DIR e sem ENROLLMENT_TOKEN")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger.Printf("agente %s iniciado; control plane %s", core.Version, cfg.ControlPlaneURL)
	if cfg.EnrollmentToken != "" && !enrollment.HasIdentity(cfg.DataDir) {
		logger.Print("token de instalação presente")
	}

	err = core.New(cfg, logger).Run(ctx)
	var fatal *core.FatalError
	if errors.As(err, &fatal) {
		return exitConfig, fatal
	}
	if err != nil {
		return 1, fmt.Errorf("ciclo do agente: %w", err)
	}
	logger.Print("agente encerrado")
	return 0, nil
}
