"""FastAPI 依赖：数据库会话、当前用户、权限校验。"""
from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AuthError, BizError, ForbiddenError
from app.db.session import get_session
from app.models.user import User
from app.services.auth import AuthService

# auto_error=False：由我们自己抛统一格式的业务异常
bearer_scheme = HTTPBearer(auto_error=False, description="Bearer JWT")

DbSession = Annotated[AsyncSession, Depends(get_session)]


def get_bearer(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
) -> str | None:
    return credentials.credentials if credentials else None


async def get_current_user(
    session: DbSession,
    token: Annotated[str | None, Depends(get_bearer)],
) -> User:
    if not token:
        raise AuthError("请先登录")
    return await AuthService(session).authenticate(token)


def header_bearer(request: Request) -> str | None:
    """从 Authorization 头里取裸令牌，但**不注册** OpenAPI 的 security 方案。

    ``HTTPBearer`` 只要出现在某条路由的依赖树里，FastAPI 就会在 OpenAPI 里把这个
    接口标成"需要鉴权"（Swagger 上挂一把锁）。可选的公开接口（商品列表/详情）不该
    有那把锁 —— 匿名请求完全正常。所以这里自己拆头，只做同一个 `Bearer ` 前缀判断。
    """
    scheme, _, token = (request.headers.get("Authorization") or "").partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


async def get_optional_user(request: Request, session: DbSession) -> User | None:
    token = header_bearer(request)
    if not token:
        return None
    try:
        user = await AuthService(session).authenticate(token)
    except BizError:
        # 只把**业务级**的"令牌不对"降级成游客（过期 / 签名错 / 已登出 / 用户被删）。
        # 不能写 except Exception：那会把 Redis 连接失败、PG 超时一起吞成"未登录"，
        # 基础设施挂掉时表现为"所有登录用户突然变游客"，而不是 500。
        return None
    return user


async def require_admin(
    user: Annotated[User, Depends(get_current_user)],
) -> User:
    if not user.is_admin:
        raise ForbiddenError("该操作需要管理员权限")
    return user


CurrentUser = Annotated[User, Depends(get_current_user)]
OptionalUser = Annotated[User | None, Depends(get_optional_user)]
AdminUser = Annotated[User, Depends(require_admin)]


def rate_limit(policy_name: str):
    """端点级限流依赖工厂：``dependencies=[Depends(rate_limit("order_create"))]``。

    为什么放在 api 层而不是 infra：``by="user"`` 需要 ``get_current_user``，
    而 infra 不该反向依赖 api。infra 只提供"按 key 扣配额"的机制，
    策略与身份绑定的编排留在依赖层。
    """
    from app.core.net import client_ip
    from app.infra.ratelimit import POLICIES, enforce_by

    policy = POLICIES[policy_name]

    if policy.by == "ip":

        async def dependency(request: Request) -> None:
            await enforce_by(policy_name, ip=client_ip(request))

        return dependency

    async def dependency_with_user(
        request: Request, user: Annotated[User, Depends(get_current_user)]
    ) -> None:
        await enforce_by(policy_name, ip=client_ip(request), user_id=user.id)

    return dependency_with_user
