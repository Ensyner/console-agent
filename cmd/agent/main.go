package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"console/agent/internal/config"
	"console/agent/internal/core"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := log.New(os.Stdout, "", log.LstdFlags)
	logger.Printf("agente iniciado; control plane %s", cfg.ControlPlaneURL)
	if cfg.EnrollmentToken != "" {
		logger.Print("token de instalação presente; a troca por identidade ainda não está implementada")
	}

	err = core.New(cfg, logger).Run(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("ciclo do agente: %w", err)
	}
	logger.Print("agente encerrado")
	return nil
}
