# AGENTS.md — agente da VPS

Binário Go instalado em cada servidor. Complementa o `AGENTS.md` do projeto `console`.

## Stack

Go (módulo `console/agent`). Sem CGO, sem framework. Roda no host da VPS, fora do compose e da pipeline Swarm.

## Estrutura

- `cmd/agent`: processo. Só carrega config, trata sinal e chama o ciclo.
- `internal/config`: ambiente (`CONTROL_PLANE_URL`, `ENROLLMENT_TOKEN`, `AGENT_DATA_DIR`, `HEARTBEAT_INTERVAL`, `OTLP_INGEST_URL`, `OTLP_LISTEN`).
- `internal/otlp`: receptor OTLP/HTTP de traces das apps da conta (plano 15). Escuta só no IP privado da VPS e repassa à ingestão com a credencial do agente.
- `internal/enrollment`: caminho da identidade. O token de instalação não é credencial permanente e não é gravado aqui.
- `internal/host`: leitura local de CPU, memória (`/proc/meminfo`, só Linux) e disco.
- `internal/swarm`: segredos de aplicação no Swarm (plano 17, ADR-008): tipos, porta para o Docker e edições puras do spec. Nada aqui guarda valor; o arquivo `secret-deliveries.json` em `AGENT_DATA_DIR` só tem modo, alvo, impressão e id do Docker secret, para reanexar depois de um deploy de fora.
- `internal/operations`: catálogo fechado de operações. Comando de shell arbitrário não entra.
- `internal/core`: ciclo até o processo receber sinal: enrollment, heartbeat, operações. `core.Version` vem do build.
- `deploy`: unit do systemd e env de exemplo, embutidos.

## Regras

- A VPS inicia a conexão com o control plane. Este processo não abre porta de gerência. A única porta que ele abre é a do receptor OTLP, e só no IP privado (RFC 1918), nunca no público nem em `0.0.0.0`.
- O navegador, a API Nest e o compose não montam o Docker socket.
- Operação nova entra no catálogo com nome estável (`recurso.acao`) e teste. Execução real só quando o canal com a API existir.
- Segredo não vai para log. O token, se estiver no ambiente, só é acusado como presente.
- Pacote de Docker, terminal, SQL, Redis ou Kafka só nasce com a operação que ele executa.

## Comandos

```bash
go test ./...
make build          # bin/agent
make dist           # binários de release + SHA256SUMS
CONTROL_PLANE_URL=http://localhost:3001 go run ./cmd/agent
```

O `make validate` do pai chama `go test ./...` nesta pasta.
