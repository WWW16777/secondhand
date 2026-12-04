"""站内信服务。"""
from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError
from app.repositories.message import MessageRepository
from app.schemas.message import MessageOut
from app.services.converters import message_to_out


class MessageService:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.repo = MessageRepository(session)

    async def list_messages(
        self,
        user_id: int,
        *,
        only_unread: bool = False,
        page: int = 1,
        page_size: int = 20,
    ) -> tuple[list[MessageOut], int]:
        items, total = await self.repo.list_by_user(
            user_id, only_unread=only_unread, page=page, page_size=page_size
        )
        return [message_to_out(m) for m in items], total

    async def unread_count(self, user_id: int) -> int:
        return await self.repo.unread_count(user_id)

    async def mark_read(self, user_id: int, message_id: int) -> None:
        ok = await self.repo.mark_read(user_id, message_id)
        if not ok:
            raise NotFoundError("站内信不存在")
        await self.session.commit()

    async def mark_all_read(self, user_id: int) -> int:
        count = await self.repo.mark_all_read(user_id)
        await self.session.commit()
        return count
