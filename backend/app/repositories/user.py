"""用户数据访问。"""
from __future__ import annotations

from sqlalchemy import or_, select

from app.models.user import User
from app.repositories.base import BaseRepository


class UserRepository(BaseRepository[User]):
    model = User

    async def get_by_username(self, username: str) -> User | None:
        return await self.find_one(User.username == username)

    async def get_by_email(self, email: str) -> User | None:
        return await self.find_one(User.email == email)

    async def get_by_username_or_email(self, identifier: str) -> User | None:
        return await self.find_one(
            or_(User.username == identifier, User.email == identifier)
        )

    async def exists_conflict(self, username: str, email: str) -> User | None:
        stmt = select(User).where(or_(User.username == username, User.email == email))
        return (await self.session.execute(stmt)).scalars().first()
