# agent

Agente da VPS do control. Processo Go que roda no servidor, lê o host e, nas próximas entregas, executa só operações do catálogo. Não entra no Docker Compose da plataforma.

## Uso local

Requer Go 1.24 ou mais novo.

```bash
cp .env.example .env
export CONTROL_PLANE_URL=http://localhost:3001
go test ./...
go run ./cmd/agent
```

O processo ainda não conecta na API. Ele valida a configuração, observa se existe `data/identity.json` e registra CPU, memória e disco até receber sinal.

Memória usada só aparece em Linux, lendo `/proc/meminfo`. No macOS o campo fica zerado. Disco usa o volume de `AGENT_DATA_DIR`.
