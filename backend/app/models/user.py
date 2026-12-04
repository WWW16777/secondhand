"""用户模型。"""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import Boolean, DateTime, Integer, String, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class User(Base, TimestampMixin):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    username: Mapped[str] = mapped_column(String(50), unique=True, index=True)
    email: Mapped[str] = mapped_column(String(120), unique=True, index=True)
    nickname: Mapped[str] = mapped_column(String(50), default="")
    hashed_password: Mapped[str] = mapped_column(String(128))

    # 邮箱验证时间。为空 = 未验证。找回密码只对已验证的邮箱开放，
    # 否则"注册时随手填了别人的邮箱"就等于把别人的账号交出去了。
    email_verified_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="邮箱验证时间；为空表示未验证，找回密码不向未验证邮箱发码",
    )

    # 令牌版本号。JWT 里带 ``ver``，每次校验与库里的值比对。
    # 改密码 / 重置密码 / 登出所有设备时 +1，所有旧令牌立刻失效。
    # 这是无状态 JWT 唯一的"吊销全部"手段（黑名单只能吊销单个 jti）。
    #
    # server_default 必须和迁移里写的一致：给已有数据的表加 NOT NULL 列时，
    # 没有默认值会直接失败；更重要的是模型和迁移一旦对不上，
    # ``alembic check`` 会报 pending diff，下一次 autogenerate 就会生成多余的 ALTER。
    token_version: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="令牌版本号；改密码/重置密码/登出所有设备时 +1，旧令牌立即失效",
    )

    # is_admin 不建索引：没有任何 SQL 按它过滤（都是取到 User 后在内存里判断），
    # 而且布尔列选择性极差，10 万用户里 2 个 true 时 planner 一定走全表扫
    is_admin: Mapped[bool] = mapped_column(Boolean, default=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)

    products = relationship("Product", back_populates="seller", lazy="raise")

    @property
    def email_verified(self) -> bool:
        """给 ``UserOut`` 用的派生字段（Pydantic 的 from_attributes 会读 property）。"""
        return self.email_verified_at is not None

    def __repr__(self) -> str:  # pragma: no cover
        return f"<User id={self.id} username={self.username}>"
