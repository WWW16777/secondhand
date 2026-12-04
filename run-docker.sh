#!/usr/bin/env bash
# ================================================================
#  一键启动（macOS / Linux）
#
#  1. 起中间件容器：PostgreSQL + Redis + Kafka（等健康检查通过）
#  2. 建好目标库（幂等，已存在则跳过）
#  3. 在本机跑后端（--reload，改代码即时生效）
#
#  端口 / 账号从根目录 .env 读取，模板见 .env.example
# ================================================================
set -uo pipefail
cd "$(dirname "$0")"

# ------------------ 读取根目录 .env（不存在就用默认值）------------------
env_get() {
  local key="$1" default="$2" value=""
  if [ -f .env ]; then
    value="$(grep -E "^${key}=" .env 2>/dev/null | tail -1 | cut -d= -f2- | tr -d '\r' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//' || true)"
  fi
  printf '%s' "${value:-$default}"
}

POSTGRES_USER="$(env_get POSTGRES_USER postgres)"
POSTGRES_PASSWORD="$(env_get POSTGRES_PASSWORD postgres)"
POSTGRES_DB="$(env_get POSTGRES_DB secondhand)"
PG_HOST_PORT="$(env_get PG_HOST_PORT 5433)"
REDIS_HOST_PORT="$(env_get REDIS_HOST_PORT 6379)"
KAFKA_HOST_PORT="$(env_get KAFKA_HOST_PORT 29092)"

echo "[1/3] 启动中间件容器（PostgreSQL / Redis / Kafka）..."
if ! docker compose up -d --wait --wait-timeout 300; then
  echo
  echo "       [错误] 中间件没起来，后端不启动。"
  echo "              后端只对接真实中间件（Redis 缓存/锁、Kafka 事件），不做降级，"
  echo "              所以这里直接中断，而不是带着连不上的中间件硬跑。"
  echo
  echo "       排查顺序：docker version -> docker compose ps -> docker compose logs kafka"
  exit 1
fi
docker compose ps

cd backend
if [ ! -x ".venv/bin/python" ]; then
  echo
  echo "[2/3] 创建虚拟环境并安装依赖（首次较慢）..."
  python3 -m venv .venv
  .venv/bin/python -m pip install --upgrade pip
  .venv/bin/python -m pip install -r requirements.txt
else
  echo
  echo "[2/3] 虚拟环境已存在，跳过安装。"
fi

export DATABASE_URL="postgresql+asyncpg://${POSTGRES_USER}:${POSTGRES_PASSWORD}@127.0.0.1:${PG_HOST_PORT}/${POSTGRES_DB}"
export REDIS_URL="redis://127.0.0.1:${REDIS_HOST_PORT}/0"
export KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:${KAFKA_HOST_PORT}"

echo "[3/3] 准备数据库并启动后端..."
echo "       PostgreSQL : ${POSTGRES_USER}@127.0.0.1:${PG_HOST_PORT}/${POSTGRES_DB}"
echo "       Redis      : 127.0.0.1:${REDIS_HOST_PORT}"
echo "       Kafka      : 127.0.0.1:${KAFKA_HOST_PORT}"
echo "       Web UI     : http://127.0.0.1:8000"
echo "       API docs   : http://127.0.0.1:8000/docs"
echo

# 目标库不存在就建一个（幂等）
.venv/bin/python scripts/create_db.py

exec .venv/bin/python -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
