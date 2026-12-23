#!/data/data/com.termux/files/usr/bin/bash
set -e

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$ROOT_DIR/config.env"

if [ ! -f "$ENV_FILE" ]; then
    echo "找不到配置文件: $ENV_FILE"
    echo "请先复制 config.env.example 为 config.env 并填入你的 Key。"
    exit 1
fi

while IFS= read -r line || [ -n "$line" ]; do
    line="${line%$'\r'}"
    case "$line" in
        ""|\#*) continue ;;
    esac
    if [[ "$line" == *=* ]]; then
        key="${line%%=*}"
        val="${line#*=}"
        key="$(echo "$key" | xargs)"
        val="$(echo "$val" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
        val="${val%\"}"
        val="${val#\"}"
        val="${val%\'}"
        val="${val#\'}"
        export "$key=$val"
    fi
done < "$ENV_FILE"

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8050}"

echo "============================================="
echo "酒馆 Base URL: http://${HOST}:${PORT}/v1"
echo "中转监控面板 : http://${HOST}:${PORT}/dashboard"
echo "酒馆 API Key : ${API_KEY:-123456}"
echo "假流式模式   : ${FAKE_STREAMING:-false}"
echo "============================================="

cd "$ROOT_DIR/app"
exec uvicorn main:app --host "$HOST" --port "$PORT"
