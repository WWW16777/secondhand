"""幂等地创建业务数据库。

背景：项目的 ``init_db()`` 只会建表，不会建库；如果目标库不存在，
启动时会报 ``database "secondhand" does not exist``，容易让人困惑。
这个脚本先连到维护库（默认 postgres），检查目标库是否存在，不存在就建。

用法（连接信息从环境变量 DATABASE_URL 里解析，和项目用的是同一份配置）：
    python scripts/create_db.py
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncpg  # noqa: E402

from app.core.config import settings  # noqa: E402


def _parse(url: str) -> dict:
    """把 SQLAlchemy 风格的 URL 拆成 asyncpg 需要的参数。"""
    normalized = url.replace("postgresql+asyncpg://", "postgresql://")
    parts = urlsplit(normalized)
    return {
        "host": parts.hostname or "127.0.0.1",
        "port": parts.port or 5432,
        "user": unquote(parts.username or "postgres"),
        "password": unquote(parts.password or ""),
        "database": unquote((parts.path or "/postgres").lstrip("/")) or "postgres",
    }


async def main() -> int:
    url = settings.resolved_database_url
    cfg = _parse(url)
    target = cfg["database"]

    try:
        conn = await asyncpg.connect(
            host=cfg["host"], port=cfg["port"], user=cfg["user"],
            password=cfg["password"], database="postgres", timeout=10,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[error] 连不上 PostgreSQL（{cfg['host']}:{cfg['port']} user={cfg['user']}）：{exc}")
        return 1

    try:
        exists = await conn.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1", target
        )
        if exists:
            print(f"[ok] 数据库 {target} 已存在")
        else:
            # CREATE DATABASE 不支持参数占位符，用标识符转义
            quoted = '"' + target.replace('"', '""') + '"'
            await conn.execute(f"CREATE DATABASE {quoted}")
            print(f"[ok] 已创建数据库 {target}")
    finally:
        await conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
