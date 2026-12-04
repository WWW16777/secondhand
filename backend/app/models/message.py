"""站内信模型。由消息消费者在收到业务事件后写入。"""
from __future__ import annotations

import enum

from sqlalchemy import Boolean, Enum as SAEnum
from sqlalchemy import ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin


class MessageCategory(str, enum.Enum):
    ORDER = "order"      # 订单相关
    PRODUCT = "product"  # 商品相关
    SYSTEM = "system"    # 系统通知


class Message(Base, TimestampMixin):
    __tablename__ = "messages"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    # user_id 不单独建索引：ix_message_user_read(user_id, is_read) 的最左前缀已覆盖，
    # 级联删除 `DELETE FROM messages WHERE user_id = ?` 走的也是它
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    title: Mapped[str] = mapped_column(String(120))
    content: Mapped[str] = mapped_column(Text, default="")
    category: Mapped[MessageCategory] = mapped_column(
        SAEnum(MessageCategory, native_enum=False, length=20, validate_strings=True),
        default=MessageCategory.SYSTEM,
    )
    # 关联业务 id（订单 id / 商品 id 等），便于前端跳转
    ref_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    is_read: Mapped[bool] = mapped_column(Boolean, default=False)

    __table_args__ = (
        # 覆盖"查我的未读消息"这一高频查询
        Index("ix_message_user_read", "user_id", "is_read"),
    )

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Message id={self.id} user={self.user_id} title={self.title}>"
