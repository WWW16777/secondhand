"""站内信数据访问。"""
from __future__ import annotations

from sqlalchemy import func, select, update

from app.models.message import Message, MessageCategory
from app.repositories.base import BaseRepository


class MessageRepository(BaseRepository[Message]):
    model = Message

    async def add(
        self,
        user_id: int,
        title: str,
        content: str = "",
        *,
        category: MessageCategory = MessageCategory.SYSTEM,
        ref_id: int | None = None,
    ) -> Message:
        message = Message(
            user_id=user_id,
            title=title,
            content=content,
            category=category,
            ref_id=ref_id,
        )
        self.session.add(message)
        await self.session.flush()
        return message

    async def list_by_user(
        self,
        user_id: int,
        *,
        only_unread: bool = False,
        page: int = 1,
        page_size: int = 20,
    ) -> tuple[list[Message], int]:
        criteria = [Message.user_id == user_id]
        if only_unread:
            criteria.append(Message.is_read.is_(False))
        total = await self.count(*criteria)
        stmt = (
            select(Message)
            .where(*criteria)
            .order_by(Message.id.desc())
            .limit(page_size)
            .offset((page - 1) * page_size)
        )
        items = list((await self.session.execute(stmt)).scalars().all())
        return items, total

    async def unread_count(self, user_id: int) -> int:
        stmt = (
            select(func.count(Message.id))
            .where(Message.user_id == user_id, Message.is_read.is_(False))
        )
        return int((await self.session.execute(stmt)).scalar_one())

    async def mark_read(self, user_id: int, message_id: int) -> bool:
        stmt = (
            update(Message)
            .where(Message.id == message_id, Message.user_id == user_id)
            .values(is_read=True)
        )
        return (await self.session.execute(stmt)).rowcount == 1

    async def mark_all_read(self, user_id: int) -> int:
        stmt = (
            update(Message)
            .where(Message.user_id == user_id, Message.is_read.is_(False))
            .values(is_read=True)
        )
        return (await self.session.execute(stmt)).rowcount or 0
