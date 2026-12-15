#!/bin/sh
# Instala ou atualiza o agente do console numa VPS Linux com systemd.
#
# Primeira instalação (comando copiado da ficha do servidor):
#   curl -fsSL https://github.com/Ensyner/console-agent/releases/latest/download/install.sh \
#     | sudo sh -s -- --url https://api.exemplo.com --token TOKEN
#
# Atualizar para a última versão (mantém identidade e config):
#   curl -fsSL .../install.sh | sudo sh
#
# Opções: --url URL da API, --token token de instalação, --version vX.Y.Z (padrão: última),
# --ingest URL da ingestão de traces (liga o receptor OTLP no IP privado; "off" desliga).
set -eu

REPO="Ensyner/console-agent"
BASE_URL="${CONSOLE_AGENT_RELEASES_URL:-https://github.com/$REPO/releases}"
BIN=/usr/local/bin/console-agent
ETC=/etc/console-agent
ENV_FILE=$ETC/agent.env
DATA=/var/lib/console-agent
UNIT=/etc/systemd/system/console-agent.service
SERVICE_USER=console-agent

API_URL=""
TOKEN=""
VERSION="latest"
INGEST_URL=""

say() { printf 'console-agent: %s\n' "$*"; }
fail() { printf 'console-agent: %s\n' "$*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --url) [ $# -ge 2 ] || fail "--url sem valor"; API_URL=$2; shift 2 ;;
    --url=*) API_URL=${1#*=}; shift ;;
    --token) [ $# -ge 2 ] || fail "--token sem valor"; TOKEN=$2; shift 2 ;;
    --token=*) TOKEN=${1#*=}; shift ;;
    --version) [ $# -ge 2 ] || fail "--version sem valor"; VERSION=$2; shift 2 ;;
    --version=*) VERSION=${1#*=}; shift ;;
    --ingest) [ $# -ge 2 ] || fail "--ingest sem valor"; INGEST_URL=$2; shift 2 ;;
    --ingest=*) INGEST_URL=${1#*=}; shift ;;
    *) fail "opção desconhecida: $1" ;;
  esac
done

API_URL=$(printf '%s' "$API_URL" | sed 's:/*$::')
case "$API_URL" in
  ""|https://*|http://localhost*|http://127.0.0.1*) ;;
  *) fail "--url precisa ser https://" ;;
esac
INGEST_URL=$(printf '%s' "$INGEST_URL" | sed 's:/*$::')
case "$INGEST_URL" in
  ""|off|https://*) ;;
  *) fail "--ingest precisa ser https:// ou off" ;;
esac
case "$TOKEN" in
  *[!A-Za-z0-9_-]*) fail "token com caractere inválido" ;;
esac
case "$VERSION" in
  latest) DOWNLOAD="$BASE_URL/latest/download" ;;
  v[0-9]*.[0-9]*.[0-9]*) DOWNLOAD="$BASE_URL/download/$VERSION" ;;
  *) fail "--version deve ser vX.Y.Z" ;;
esac

[ "$(id -u)" = 0 ] || fail "rode como root (sudo)"
[ "$(uname -s)" = Linux ] || fail "só Linux é suportado"
if [ ! -d /run/systemd/system ] || ! command -v systemctl >/dev/null 2>&1; then
  fail "systemd não encontrado"
fi
for tool in curl sha256sum install mktemp; do
  command -v "$tool" >/dev/null 2>&1 || fail "$tool não encontrado"
done

case "$(uname -m)" in
  x86_64|amd64) ARCH=amd64 ;;
  aarch64|arm64) ARCH=arm64 ;;
  *) fail "arquitetura não suportada: $(uname -m)" ;;
esac

FIRST_INSTALL=0
if [ -n "$TOKEN" ]; then
  [ -n "$API_URL" ] || fail "--token precisa de --url"
  FIRST_INSTALL=1
elif [ ! -f "$ENV_FILE" ] || [ ! -f "$DATA/identity.json" ]; then
  fail "agente não instalado: use --url e --token da ficha do servidor"
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT INT TERM
ASSET="console-agent_linux_$ARCH"

say "baixando $ASSET ($VERSION)"
curl -fsSL --retry 3 -o "$TMP/$ASSET" "$DOWNLOAD/$ASSET" || fail "download do binário falhou"
curl -fsSL --retry 3 -o "$TMP/SHA256SUMS" "$DOWNLOAD/SHA256SUMS" || fail "download do SHA256SUMS falhou"
(cd "$TMP" && grep " $ASSET\$" SHA256SUMS | sha256sum -c - >/dev/null 2>&1) || fail "hash do binário não confere; nada foi instalado"
chmod 0755 "$TMP/$ASSET"
NEW_VERSION=$("$TMP/$ASSET" --version) || fail "o binário baixado não roda nesta máquina"

if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$SERVICE_USER" \
    || fail "não foi possível criar o usuário $SERVICE_USER"
fi

install -d -m 0700 -o root -g root "$ETC"
if [ "$FIRST_INSTALL" = 1 ]; then
  # Reinstalação com token novo: a identidade antiga sai do caminho.
  if [ -f "$DATA/identity.json" ]; then
    mv "$DATA/identity.json" "$DATA/identity.json.$(date +%Y%m%d%H%M%S).bak"
  fi
  (umask 077 && {
    printf 'CONTROL_PLANE_URL=%s\n' "$API_URL"
    printf 'ENROLLMENT_TOKEN=%s\n' "$TOKEN"
    printf 'HEARTBEAT_INTERVAL=30s\n'
  } > "$ENV_FILE.tmp")
  mv "$ENV_FILE.tmp" "$ENV_FILE"
fi
chmod 0600 "$ENV_FILE"
if [ -n "$INGEST_URL" ]; then
  sed -i '/^OTLP_INGEST_URL=/d' "$ENV_FILE"
  if [ "$INGEST_URL" != off ]; then
    printf 'OTLP_INGEST_URL=%s\n' "$INGEST_URL" >> "$ENV_FILE"
    say "receptor de traces ligado no IP privado, porta 4318"
  else
    say "receptor de traces desligado"
  fi
fi

"$TMP/$ASSET" print-unit > "$TMP/unit"
if getent group docker >/dev/null 2>&1; then
  sed -i 's/^#SupplementaryGroups=docker$/SupplementaryGroups=docker/' "$TMP/unit"
else
  say "grupo docker não existe; operações de Docker vão falhar até o Docker ser instalado"
fi

install -m 0755 "$TMP/$ASSET" "$BIN"
install -m 0644 "$TMP/unit" "$UNIT"
systemctl daemon-reload
systemctl enable console-agent >/dev/null 2>&1
systemctl restart console-agent

if [ "$FIRST_INSTALL" = 1 ]; then
  say "aguardando o registro na API"
  i=0
  while [ ! -f "$DATA/identity.json" ]; do
    i=$((i + 1))
    if [ "$i" -gt 30 ] || ! systemctl is-active --quiet console-agent; then
      journalctl -u console-agent -n 20 --no-pager >&2 || true
      fail "o agente não se registrou; veja o log acima"
    fi
    sleep 1
  done
  # O token é de uso único: depois do registro ele sai do arquivo.
  sed -i 's/^ENROLLMENT_TOKEN=.*/ENROLLMENT_TOKEN=/' "$ENV_FILE"
  say "agente $NEW_VERSION instalado e registrado"
else
  say "agente atualizado para $NEW_VERSION"
fi
