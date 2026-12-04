"""数据库会话与初始化。

只对接 PostgreSQL（asyncpg 异步驱动）。连接串来自 ``settings.DATABASE_URL``，
没有连接串就直接报错，不会退化成 SQLite。
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import settings
from app.core.logging import get_logger
from app.db.base import Base

logger = get_logger(__name__)

engine: AsyncEngine = create_async_engine(
    settings.resolved_database_url,
    echo=False,
    future=True,
    # 连接池：预检 + 定期回收，避免拿到被中间件掐掉的空闲连接
    pool_size=settings.DB_POOL_SIZE,
    max_overflow=settings.DB_MAX_OVERFLOW,
    pool_pre_ping=True,
    pool_recycle=1800,
    # 池满后最多等 5 秒。默认 30 秒会让接口在连接耗尽时"假死"半分钟，
    # 前端看到的是超时而不是一个明确的 503。
    pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
    connect_args={
        # 客户端侧：单条命令超过 10 秒直接抛，把连接还回池子
        "command_timeout": settings.DB_COMMAND_TIMEOUT_SECONDS,
        # 数据库侧：即使客户端断开，慢 SQL 也会继续占着后端连接。
        # 必须两边都设，只设一边等于没设。
        "server_settings": {
            "statement_timeout": str(settings.DB_STATEMENT_TIMEOUT_MS),
            "application_name": settings.APP_NAME,
        },
    },
)

SessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


BACKEND_DIR = Path(__file__).resolve().parents[2]


def _upgrade_to_head() -> None:
    """同步执行一次 Alembic 升级（放到线程里跑，见 init_db）。"""
    from alembic import command
    from alembic.config import Config

    cfg = Config(str(BACKEND_DIR / "alembic.ini"))
    cfg.set_main_option("script_location", str(BACKEND_DIR / "migrations"))
    # 让 env.py 跳过 fileConfig：它是给命令行 alembic 用的，
    # 在服务进程里执行会把应用刚配好的日志 handlers 顶掉
    cfg.attributes["skip_logging"] = True
    # env.py 里的连接串取自 settings，这里不传 URL，避免两处来源打架
    command.upgrade(cfg, "head")


async def init_db() -> None:
    """把库升到最新版本（Alembic）。

    为什么不用 ``create_all``：它只会"补建缺失的表"，**不会给已有表加列**。
    改造过程中每次加字段（token_version、images……）都得手工 ALTER 或者删库重建。
    换成迁移之后，空库和旧库走同一条路径，schema 的演进有版本号可查。

    注意 ``alembic/env.py`` 内部调用 ``asyncio.run()``，在已经运行的事件循环里
    直接调会抛 "cannot be called from a running event loop"，所以必须丢到线程里。
    """
    from app import models  # noqa: F401  确保模型已注册，autogenerate 不会误判删表

    await asyncio.to_thread(_upgrade_to_head)
    logger.info("数据库迁移完成：PostgreSQL → head")


async def drop_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


async def ping_db() -> bool:
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception as exc:  # noqa: BLE001
        logger.warning("数据库连接失败：%s", exc)
        return False


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI 依赖：每个请求一个会话，自动提交/回滚。"""
    async with SessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


async def close_db() -> None:
    await engine.dispose()
