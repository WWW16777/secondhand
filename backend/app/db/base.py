"""ORM 基础设施：DeclarativeBase、时间戳混入、UTC 时间工具。

时间类型直接用 PostgreSQL 原生的 ``timestamptz``（``DateTime(timezone=True)``）：
库内以 UTC 存储，取出来是带 UTC 时区的 aware datetime，不需要自定义 TypeDecorator。
"""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import DateTime
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    """带时区的当前 UTC 时间。所有时间字段的唯一来源。"""
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    """所有 ORM 模型的基类。"""


class TimestampMixin:
    """created_at / updated_at 通用字段。"""

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow, nullable=False
    )
