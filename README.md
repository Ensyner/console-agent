# console-agent

Agente do console. É o processo Go instalado em cada VPS. Ele lê o próprio host e, nas próximas entregas, executa só operações de um catálogo fechado. A conexão nasce na VPS e vai até a API. Este processo não abre porta de gerência.

Repositório: https://github.com/Ensyner/console-agent

A API está em `console-api`. O painel está em `console-app`. No projeto local, esta pasta é `projects/console/agent`. Não entra no Docker Compose nem na pipeline Swarm da plataforma: o socket do Docker, quando existir, fica na VPS, nunca no container da API.

## O que ele faz hoje

Binário único, módulo `console/agent`, sem CGO e sem framework. Go 1.24 ou mais novo.

| Pacote | Função |
| --- | --- |
| `cmd/agent` | Sobe o processo, lê a config, trata SIGINT/SIGTERM e chama o ciclo. Sai com 78 quando reiniciar não adianta |
| `deploy` | Script de instalação, unit do systemd e exemplo do arquivo de env. A unit vai embutida no binário (`print-unit`) |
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
make build    # bin/agent, com a versão do git describe
make test
make fmt
make dist     # dist/: linux amd64 e arm64 estáticos + SHA256SUMS
```

## Release

A tag `vX.Y.Z` na main dispara `.github/workflows/release.yml`: testa, gera `make dist VERSION=<tag>`, confere que `--version` devolve a tag e publica no GitHub Releases:

- `console-agent_linux_amd64`
- `console-agent_linux_arm64`
- `install.sh`
- `SHA256SUMS`

```bash
git tag v0.2.0 && git push origin v0.2.0
```

Os binários são estáticos (`CGO_ENABLED=0`, `-trimpath`), então rodam em qualquer Linux sem dependência. A versão vai no heartbeat e aparece na ficha do servidor. `console-agent --version` mostra a versão sem subir o agente. Build sem tag mostra `dev`. O `.github/workflows/ci.yml` roda formatação, vet, testes e o build a cada push na main e em PR.

O `make validate` do projeto pai detecta o `go.mod` e roda `go test ./...` aqui. Nos outros apps ele continua rodando `yarn validate`.

Encerre com Ctrl+C. O processo registra o encerramento e sai.

## Na VPS (systemd)

O comando sai pronto da ficha do servidor:

```bash
curl -fsSL https://github.com/Ensyner/console-agent/releases/latest/download/install.sh \
  | sudo sh -s -- --url https://api.exemplo.com --token TOKEN
```

O [deploy/install.sh](./deploy/install.sh) (POSIX `sh`):

1. Confere root, Linux, systemd e a arquitetura (amd64 ou arm64).
2. Baixa o binário e o `SHA256SUMS` da release e confere o hash. Se não bater, não instala nada.
3. Cria o usuário `console-agent`, grava `/etc/console-agent/agent.env` (0600) e a unit que o próprio binário imprime (`console-agent print-unit`). Com o grupo `docker` presente, liga `SupplementaryGroups=docker`.
4. Sobe o serviço, espera o registro (`identity.json`) por até 30 s e apaga o token do arquivo de env.

Atualizar para a última versão: `curl -fsSL .../install.sh | sudo sh` (mantém config e identidade). Versão fixa: `--version vX.Y.Z`. Rodar de novo com `--token` reinstala com token novo e guarda a identidade antiga como `.bak`.

Instalação manual, sem o script:

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin console-agent
sudo install -m 0755 bin/agent /usr/local/bin/console-agent
sudo install -d -m 0700 /etc/console-agent
sudo install -m 0600 deploy/systemd/agent.env.example /etc/console-agent/agent.env   # preencha URL e token
sudo install -m 0644 deploy/systemd/console-agent.service /etc/systemd/system/
# Com Docker na VPS: descomente SupplementaryGroups=docker na unit.
sudo systemctl daemon-reload
sudo systemctl enable --now console-agent
journalctl -u console-agent -f
```

- Roda como `console-agent`, sem capabilities, com o sistema de arquivos só leitura. Só grava em `/var/lib/console-agent` (0700).
- O systemd lê `/etc/console-agent/agent.env` como root, então o arquivo fica 0600. Depois da primeira subida, o token pode sair dele.
- Queda de rede ou erro 5xx da API vira log, e o ciclo tenta de novo no próximo intervalo. O processo não cai por isso.
- Sai com 78 e o systemd não reinicia (`RestartPreventExitStatus=78`) quando falta config, o token de instalação foi recusado ou a credencial foi revogada (401/403). Para voltar: gere um token novo na ficha, ponha no env, apague `identity.json` e reinicie o serviço.
- No `SIGTERM`, os pedidos em curso à API são cancelados e o processo sai. Um resultado que não chegou fica no `operations.json` e é reenviado na próxima subida.
- Sob o systemd o log sai sem data, porque o journal já carimba a hora.
- Quem está no grupo `docker` tem, na prática, poder de root na VPS. É o custo de falar com o socket; o catálogo fechado é o que limita o agente.

`systemd-analyze security` dá 1.5 (OK) para esta unit.

## Limites de segurança

- A VPS é quem abre a conexão. Nada neste repositório publica porta administrativa.
- O catálogo não aceita comando de shell arbitrário.
- Segredo não vai para o log.
- O Docker socket não é montado no compose da API nem do painel.

Convenções dos pacotes estão em [AGENTS.md](./AGENTS.md).
