@echo off
REM ================================================================
REM  一键启动（Windows）
REM
REM  1. 起中间件容器：PostgreSQL + Redis + Kafka（等健康检查通过）
REM  2. 建好目标库（幂等，已存在则跳过）
REM  3. 在本机跑后端（--reload，改代码即时生效）
REM
REM  端口 / 账号从根目录 .env 读取，模板见 .env.example
REM  为什么后端不在容器里跑：--reload 即时生效、断点调试方便。
REM ================================================================
setlocal
cd /d "%~dp0"

REM ------------------ 读取根目录 .env（不存在就用默认值）------------------
set POSTGRES_USER=postgres
set POSTGRES_PASSWORD=postgres
set POSTGRES_DB=secondhand
set PG_HOST_PORT=5433
set REDIS_HOST_PORT=6379
set KAFKA_HOST_PORT=29092

if exist ".env" (
    for /f "usebackq eol=# tokens=1,* delims==" %%a in (".env") do (
        if not "%%b"=="" (
            if /i "%%a"=="POSTGRES_USER"     set POSTGRES_USER=%%b
            if /i "%%a"=="POSTGRES_PASSWORD" set POSTGRES_PASSWORD=%%b
            if /i "%%a"=="POSTGRES_DB"       set POSTGRES_DB=%%b
            if /i "%%a"=="PG_HOST_PORT"      set PG_HOST_PORT=%%b
            if /i "%%a"=="REDIS_HOST_PORT"   set REDIS_HOST_PORT=%%b
            if /i "%%a"=="KAFKA_HOST_PORT"   set KAFKA_HOST_PORT=%%b
        )
    )
)

echo [1/3] 启动中间件容器（PostgreSQL / Redis / Kafka）...
docker compose up -d --wait --wait-timeout 300
if errorlevel 1 (
    echo.
    echo        [错误] 中间件没起来，后端不启动。
    echo               后端只对接真实中间件（Redis 缓存/锁、Kafka 事件），不做降级，
    echo               所以这里直接中断，而不是带着连不上的中间件硬跑。
    echo.
    echo        排查顺序：docker version  ^-^>  docker compose ps  ^-^>  docker compose logs kafka
    echo.
    pause
    exit /b 1
)
docker compose ps

cd backend
if not exist ".venv\Scripts\python.exe" (
    echo.
    echo [2/3] 创建虚拟环境并安装依赖（首次较慢）...
    python -m venv .venv
    ".venv\Scripts\python.exe" -m pip install --upgrade pip
    ".venv\Scripts\python.exe" -m pip install -r requirements.txt
) else (
    echo.
    echo [2/3] 虚拟环境已存在，跳过安装。
)

set DATABASE_URL=postgresql+asyncpg://%POSTGRES_USER%:%POSTGRES_PASSWORD%@127.0.0.1:%PG_HOST_PORT%/%POSTGRES_DB%
set REDIS_URL=redis://127.0.0.1:%REDIS_HOST_PORT%/0
set KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:%KAFKA_HOST_PORT%

echo [3/3] 准备数据库并启动后端...
echo        PostgreSQL : %POSTGRES_USER%@127.0.0.1:%PG_HOST_PORT%/%POSTGRES_DB%
echo        Redis      : 127.0.0.1:%REDIS_HOST_PORT%
echo        Kafka      : 127.0.0.1:%KAFKA_HOST_PORT%
echo        Web UI     : http://127.0.0.1:8000
echo        API docs   : http://127.0.0.1:8000/docs
echo.

REM 目标库不存在就建一个（幂等）
".venv\Scripts\python.exe" scripts\create_db.py

".venv\Scripts\python.exe" -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000

endlocal
