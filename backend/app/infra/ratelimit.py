"""限流。

三层结构，各管一件事：

| 层 | 位置 | 维度 | 组件故障时 |
|---|---|---|---|
| 全局兜底 | ``RateLimitMiddleware`` | 客户端 IP | **放行**（不能让 Redis 挂掉=全站 503） |
| 端点策略 | ``rate_limit("login")`` 等依赖 | IP / 用户 / IP+用户名 | 按策略声明（认证类 fail-closed） |

计数用**滑动窗口**（ZSET + Lua 原子执行），不是固定窗口：
固定窗口在边界处能打出双倍流量（59.9s 打满一次、60.1s 再打满一次），
而且 ``INCR`` + ``EXPIRE`` 两次往返之间进程崩掉，key 会失去 TTL。
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Literal

from fastapi import Request

from app.core.config import settings
from app.core.exceptions import ErrorCode, InfraError, RateLimitError
from app.core.logging import get_logger
from app.core.net import client_ip, client_ip_from_scope
from app.infra.cache import CacheBackend, get_cache

logger = get_logger(__name__)


@dataclass(frozen=True)
class Policy:
    name: str
    limit: int
    window: int
    by: Literal["ip", "user", "ip+user"]
    fail_closed: bool = False
    description: str = ""


# 所有端点级策略集中在这里，改阈值不用翻业务代码
POLICIES: dict[str, Policy] = {
    "login": Policy("login", 10, 60, "ip", fail_closed=True, description="登录：IP+用户名 10 次/分"),
    "register": Policy("register", 5, 3600, "ip", fail_closed=True, description="注册：每 IP 5 次/小时"),
    "password_forgot": Policy(
        "password_forgot",
        10,
        3600,
        "ip",
        fail_closed=True,
        description="找回密码申请：每 IP 10 次/小时",
    ),
    "password_reset": Policy(
        "password_reset",
        10,
        3600,
        "ip",
        fail_closed=True,
        description="重置密码提交：每 IP 10 次/小时",
    ),
    "email_verify": Policy(
        "email_verify", 10, 3600, "user", description="邮箱验证：每用户 10 次/小时"
    ),
    "order_create": Policy("order_create", 20, 60, "user", description="下单：每用户 20 次/分"),
    "product_create": Policy(
        "product_create", 30, 3600, "user", description="发布商品：每用户 30 次/小时"
    ),
    "image_upload": Policy(
        "image_upload", 30, 3600, "user", description="上传图片：每用户 30 次/小时"
    ),
}


async def enforce(policy: Policy, identity: str) -> None:
    """按策略扣一次配额，超限抛 429；组件故障时按策略决定放行还是 503。"""
    cache = get_cache()
    key = f"rl:{policy.name}:{identity}"
    try:
        allowed, count, retry = await cache.window_hit(key, policy.limit, policy.window)
    except Exception as exc:  # noqa: BLE001
        if policy.fail_closed:
            # 认证 / 发信这类接口不能"限流失效就随便打"：Redis 挂掉时宁可拒绝服务，
            # 也不能让登录爆破变成无上限。
            logger.exception("限流组件不可用，策略要求拒绝：scope=%s", policy.name)
            raise InfraError("服务繁忙，请稍后再试") from exc
        logger.warning("限流组件不可用，放行：scope=%s", policy.name, exc_info=True)
        return

    if not allowed:
        logger.warning(
            "触发限流 scope=%s identity=%s count=%d limit=%d",
            policy.name,
            identity,
            count,
            policy.limit,
        )
        raise RateLimitError(
            f"请求过于频繁，请 {retry} 秒后再试",
            data={"retry_after": retry, "scope": policy.name},
        )


async def enforce_by(
    policy_name: str,
    *,
    ip: str | None = None,
    user_id: int | None = None,
) -> None:
    """端点依赖的底层实现：按策略声明的维度拼 identity。"""
    policy = POLICIES[policy_name]
    if policy.by == "ip":
        identity = ip or "unknown"
    elif policy.by == "user":
        identity = str(user_id) if user_id is not None else (ip or "unknown")
    else:
        identity = f"{ip or 'unknown'}:{user_id}"
    await enforce(policy, identity)


class RateLimitMiddleware:
    """全局兜底限流（纯 ASGI 实现，无框架版本耦合）。

    刻意 **fail-open**：这一层只是"防单个客户端把服务打满"的粗筛，
    Redis 出故障时让全站 503 的代价比暂时失去限流大得多。
    真正不能失守的认证类接口有各自的 ``fail_closed`` 策略。
    """

    def __init__(
        self,
        app,
        *,
        scope: str = "global",
        max_requests: int | None = None,
        window: int | None = None,
        exclude_paths: tuple[str, ...] = (),
        cache: CacheBackend | None = None,
    ) -> None:
        self.app = app
        self.scope_name = scope
        self.max_requests = max_requests or settings.RATE_LIMIT_MAX_REQUESTS
        self.window = window or settings.RATE_LIMIT_WINDOW_SECONDS
        self.exclude_paths = exclude_paths
        self._cache = cache

    @property
    def cache(self) -> CacheBackend:
        return self._cache or get_cache()

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http" or scope["method"] == "OPTIONS":
            return await self.app(scope, receive, send)

        path = scope.get("path", "")
        if any(path.startswith(p) for p in self.exclude_paths):
            return await self.app(scope, receive, send)

        identity = client_ip_from_scope(scope)
        try:
            allowed, count, retry = await self.cache.window_hit(
                f"rl:{self.scope_name}:{identity}", self.max_requests, self.window
            )
        except Exception:  # noqa: BLE001 限流组件故障不应阻塞主流程
            logger.exception("限流中间件异常，已放行请求")
            return await self.app(scope, receive, send)

        if not allowed:
            logger.warning(
                "触发全局限流 ip=%s path=%s count=%d limit=%d",
                identity,
                path,
                count,
                self.max_requests,
            )
            await self._reject(send, retry)
            return

        await self.app(scope, receive, send)

    @staticmethod
    async def _reject(send, retry_after: int) -> None:
        body = json.dumps(
            {
                "code": ErrorCode.RATE_LIMITED,
                "message": f"请求过于频繁，请 {retry_after} 秒后再试",
                "data": {"retry_after": retry_after, "scope": "global"},
            },
            ensure_ascii=False,
        ).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 429,
                "headers": [
                    (b"content-type", b"application/json; charset=utf-8"),
                    (b"retry-after", str(retry_after).encode()),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})


async def login_rate_limit(request: Request) -> None:
    """登录依赖：按 IP + 用户名计数。

    只看 IP 挡不住"同一台机器撞很多账号"，只看用户名挡不住"很多 IP 撞一个账号"，
    所以两个拼起来；账号级锁定在 ``AuthService`` 里另有一层。

    阈值读 ``settings.LOGIN_RATE_LIMIT_MAX`` 而不是写死 10：
    测试要把窗口收紧到 8 才能少打几次请求。
    """
    policy = Policy(
        "login",
        settings.LOGIN_RATE_LIMIT_MAX,
        settings.RATE_LIMIT_WINDOW_SECONDS,
        "ip",
        fail_closed=True,
    )
    try:
        payload = await request.json()
        username = str(payload.get("username", ""))[:50]
    except Exception:  # noqa: BLE001
        username = ""
    await enforce(policy, f"{client_ip(request)}:{username}")
