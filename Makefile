.PHONY: test build run fmt

test: ## Testes do agente
	go test ./...

build: ## Binário em bin/agent
	mkdir -p bin
	go build -o bin/agent ./cmd/agent

run: ## Sobe o processo no host (exige CONTROL_PLANE_URL)
	go run ./cmd/agent

fmt: ## Formata o código
	gofmt -w .
