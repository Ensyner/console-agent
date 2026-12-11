# console-agent

Agente do console. É o processo Go instalado em cada VPS. Ele lê o próprio host e, nas próximas entregas, executa só operações de um catálogo fechado. A conexão nasce na VPS e vai até a API. Este processo não abre porta de gerência.

Repositório: https://github.com/Ensyner/console-agent

A API está em `console-api`. O painel está em `console-app`. No projeto local, esta pasta é `projects/console/agent`. Não entra no Docker Compose nem na pipeline Swarm da plataforma: o socket do Docker, quando existir, fica na VPS, nunca no container da API.

## O que ele faz hoje

Binário único, módulo `console/agent`, sem CGO e sem framework. Go 1.24 ou mais novo.

| Pacote | Função |
| --- | --- |
| `cmd/agent` | Sobe o processo, lê a config, trata SIGINT/SIGTERM e chama o ciclo |
| `internal/config` | Exige `CONTROL_PLANE_URL`. Lê token, diretório de dados e intervalo |
| `internal/enrollment` | Lê e grava `identity.json` (permissão 0600) em `AGENT_DATA_DIR` |
| `internal/plane` | Cliente HTTP da API: `/agent-enroll`, `/agent-heartbeat` e `/agent-operations/:id/result` |
| `internal/host` | Lê quantidade de CPUs, uso de disco do diretório de dados e, no Linux, uso de memória em `/proc/meminfo` |
| `internal/operations` | Catálogo fechado e execução. Qualquer outro nome, inclusive shell livre, é recusado |
| `internal/docker` | Cliente do Docker Engine pelo socket local (`/var/run/docker.sock`). Nunca por TCP |
| `internal/core` | A cada intervalo: troca o token por identidade se preciso, manda o heartbeat, executa as operações pendentes e devolve o resultado |

Catálogo atual:

- `host.metrics.read`
- `docker.service.list`
- `docker.container.list`
- `docker.service.restart`

Na primeira subida com `ENROLLMENT_TOKEN`, o agente troca o token por uma credencial em `/agent-enroll` e grava `identity.json`. O token não é gravado nem logado. Com a identidade presente, o token é ignorado.

O heartbeat envia versão, uptime, CPUs e as razões de memória e disco (nulas quando não dá para ler). A resposta traz as operações pendentes; cada uma é executada e o resultado volta em `/agent-operations/:id/result`. Cada operação traz um prazo (`deadlineAt`). Se chegar vencida, o agente não executa e devolve falha com "prazo vencido". O desfecho de cada operação fica em `AGENT_DATA_DIR/operations.json` (0600) por 24 horas: a mesma operação nunca roda duas vezes, e um resultado que não chegou à API é reenviado no próximo heartbeat. Resposta 4xx da API (exceto 408 e 429) descarta o reenvio.

Sem o socket do Docker, as operações de Docker falham com mensagem explicada; o agente não instala o Docker.

## O que ele ainda não faz

- Rodar como serviço (systemd), binário publicado e script de instalação.
- Terminal, SQL, Redis ou Kafka. Pacote novo só aparece junto com a operação que ele executa.

## Configuração

Copie `.env.example` e exporte as variáveis no ambiente. O processo não lê arquivo `.env` sozinho.

| Variável | Função |
| --- | --- |
| `CONTROL_PLANE_URL` | Obrigatória. URL da API. Sem ela o processo não sobe |
| `ENROLLMENT_TOKEN` | Token de uso único da ficha do servidor. Usado só enquanto não houver `identity.json`; o valor não é logado |
| `AGENT_DATA_DIR` | Onde a identidade é gravada. Padrão `data` |
| `HEARTBEAT_INTERVAL` | Duração Go, por exemplo `30s` ou `1m`. Padrão 30 segundos. Zero ou valor inválido impedem a subida |

## Como rodar

```bash
export CONTROL_PLANE_URL=http://localhost:3001
go test ./...
go run ./cmd/agent
```

Binário:

```bash
make build    # bin/agent
make test
make fmt
```

O `make validate` do projeto pai detecta o `go.mod` e roda `go test ./...` aqui. Nos outros apps ele continua rodando `yarn validate`.

Encerre com Ctrl+C. O processo registra o encerramento e sai.

## Limites de segurança

- A VPS é quem abre a conexão. Nada neste repositório publica porta administrativa.
- O catálogo não aceita comando de shell arbitrário.
- Segredo não vai para o log.
- O Docker socket não é montado no compose da API nem do painel.

Convenções dos pacotes estão em [AGENTS.md](./AGENTS.md).
