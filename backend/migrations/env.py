"""Alembic 运行环境（异步版）。

连接串取自 ``app.core.config.settings``，和 Web 应用同一来源 —— 不允许出现
"应用连 A 库、迁移改 B 库"这种事。
"""
from __future__ import annotations

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.ext.asyncio import async_engine_from_config

from app.core.config import settings
from app.db.base import Base

# 必须导入所有模型，否则 Base.metadata 里没有表，autogenerate 会生成"删表"迁移
from app import models  # noqa: F401

config = context.config

if config.config_file_name is not None and not config.attributes.get("skip_logging"):
    # 只有命令行直接跑 alembic 时才读 ini 里的 logging 配置。
    # 服务启动时也会调升级，那时**绝不能**执行 fileConfig —— 它会重配 root logger
    # （按 ini 里的 WARN 级别 + 自己的 handler），把应用已有的日志配置整个顶掉，
    # 结果是"启动之后业务日志全部消失"，而且很难想到是迁移干的。
    try:
        fileConfig(config.config_file_name)
    except Exception:  # noqa: BLE001 日志配置失败不该阻断迁移
        pass

# set_main_option 会做 % 插值，密码里带 % 时必须转义
config.set_main_option("sqlalchemy.url", settings.resolved_database_url.replace("%", "%%"))

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        # 让 ALTER COLUMN 的 server_default 比较也生效
        compare_server_default=True,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
