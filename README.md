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
| `internal/enrollment` | Diz se `identity.json` já existe no diretório de dados. Não grava o token |
| `internal/host` | Lê quantidade de CPUs, uso de disco do diretório de dados e, no Linux, uso de memória em `/proc/meminfo` |
| `internal/operations` | Catálogo fechado de nomes. Qualquer outro nome, inclusive shell livre, é recusado |
| `internal/core` | A cada intervalo, registra um heartbeat local até o processo receber sinal |

O catálogo atual tem três nomes e ainda não executa nenhum deles na máquina:

- `host.metrics.read`
- `docker.service.list`
- `docker.service.restart`

No log, o heartbeat mostra se a identidade está presente ou ausente, a quantidade de CPUs e as razões de memória e disco. Memória fora do Linux fica em zero porque não existe `/proc/meminfo`; isso não significa máquina ociosa. Disco é o volume de `AGENT_DATA_DIR` (padrão `./data`).

Se `ENROLLMENT_TOKEN` estiver definido, o processo só registra que o token está presente. Não imprime o valor, não grava o token e não troca o token por identidade. Essa troca ainda não existe.

## O que ele ainda não faz

Não disca para a API, mesmo com `CONTROL_PLANE_URL` preenchida. Não há enrollment, certificado, heartbeat remoto, cliente Docker, terminal, SQL, Redis ou Kafka. Pacote novo só aparece junto com a operação que ele executa.

A identidade futura é o arquivo `identity.json` dentro de `AGENT_DATA_DIR`. O token de instalação é de uso único e não vira credencial permanente.

## Configuração

Copie `.env.example` e exporte as variáveis no ambiente. O processo não lê arquivo `.env` sozinho.

| Variável | Função |
| --- | --- |
| `CONTROL_PLANE_URL` | Obrigatória. URL da API. Sem ela o processo não sobe |
| `ENROLLMENT_TOKEN` | Opcional. Presença é logada; o valor não |
| `AGENT_DATA_DIR` | Onde a identidade será gravada. Padrão `data` |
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
