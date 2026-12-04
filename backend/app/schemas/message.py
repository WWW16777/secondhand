"""站内信响应模型。"""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.models.message import MessageCategory


class MessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    title: str
    content: str
    category: MessageCategory
    ref_id: int | None = None
    is_read: bool
    created_at: datetime


class MessageUnreadCount(BaseModel):
    unread: int
