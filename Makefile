.PHONY: test build run fmt fmt-check vet dist clean

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
PLATFORMS := linux/amd64 linux/arm64
LDFLAGS := -s -w -X console/agent/internal/core.Version=$(VERSION)

test: ## Testes do agente
	go test ./...

vet: ## go vet
	go vet ./...

build: ## Binário local em bin/agent
	mkdir -p bin
	go build -ldflags "$(LDFLAGS)" -o bin/agent ./cmd/agent

run: ## Sobe o processo no host (exige CONTROL_PLANE_URL)
	go run ./cmd/agent

fmt: ## Formata o código
	gofmt -w .

fmt-check: ## Falha se algum arquivo não estiver formatado
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)

dist: clean ## Binários estáticos de release em dist/ com SHA256SUMS
	mkdir -p dist
	@for platform in $(PLATFORMS); do \
		os=$${platform%/*}; arch=$${platform#*/}; \
		echo "build $$os/$$arch"; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -trimpath -buildvcs=false \
			-ldflags "$(LDFLAGS)" -o dist/console-agent_$${os}_$${arch} ./cmd/agent || exit 1; \
	done
	install -m 0755 deploy/install.sh dist/install.sh
	cd dist && sha256sum console-agent_* install.sh > SHA256SUMS

clean:
	rm -rf dist
