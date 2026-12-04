"""认证授权服务：注册、登录、登出、令牌校验、密码找回、邮箱验证。

安全相关的三条主线（都在这个文件里）：
1. **令牌吊销**：``users.token_version`` + JWT 的 ``ver`` claim。改密码 / 重置密码 /
   登出所有设备时 +1，全部旧令牌立刻失效（黑名单只能吊销单个 jti，做不到这一点）。
2. **账号锁定**：同一账号连续失败 N 次锁 M 秒。按 IP 限流挡不住"换 IP 撞同一个账号"。
3. **找回密码**：只对**已验证**的邮箱开放，验证码一次性、有冷却和小时上限。
"""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import (
    AuthError,
    BusinessError,
    ConflictError,
    RateLimitError,
    TokenRevokedError,
)
from app.core.logging import get_logger
from app.core.security import (
    create_access_token,
    decode_token,
    hash_password,
    verify_password,
)
from app.db.base import utcnow
from app.infra.cache import CacheBackend, get_cache
from app.models.user import User
from app.repositories.user import UserRepository
from app.schemas.user import LoginIn, UserRegister
from app.services.verification import (
    PURPOSE_RESET,
    PURPOSE_VERIFY_EMAIL,
    VerificationService,
)

logger = get_logger(__name__)

BLACKLIST_PREFIX = "jwt:blacklist:"
LOGIN_FAIL_PREFIX = "login:fail:"


class AuthService:
    def __init__(
        self,
        session: AsyncSession,
        cache: CacheBackend | None = None,
        verification: VerificationService | None = None,
    ) -> None:
        self.session = session
        self.users = UserRepository(session)
        self.cache = cache or get_cache()
        self.verification = verification or VerificationService(self.cache)

    # ----------------------------- 注册 -----------------------------
    async def register(self, data: UserRegister) -> User:
        if await self.users.get_by_username(data.username):
            raise ConflictError("用户名已被占用")
        if await self.users.get_by_email(data.email):
            raise ConflictError("邮箱已被注册")

        user = User(
            username=data.username,
            email=data.email,
            nickname=data.nickname or data.username,
            hashed_password=hash_password(data.password),
        )
        # try 必须把 add() 也包进来：``BaseRepository.add`` 内部就 flush()，
        # 并发注册撞唯一约束时 IntegrityError 在 flush 抛，而不是等到 commit。
        # 早先版本只包了 commit，这段 except 实际上永远不会执行（死代码），
        # 两个请求同时注册同一用户名会得到 500 而不是 409。
        try:
            await self.users.add(user)
            await self.session.commit()
        except IntegrityError as exc:
            # 上面两次查重和写入之间有窗口：两边都能通过查重，最终由数据库唯一约束兜底
            await self.session.rollback()
            raise ConflictError("用户名或邮箱已被占用") from exc
        logger.info("新用户注册：%s", user.username)
        return user

    # ----------------------------- 登录 -----------------------------
    async def login(self, data: LoginIn) -> tuple[str, int, User]:
        user = await self.users.get_by_username_or_email(data.username)

        # 锁定检查放在密码校验之前：锁定期间连 bcrypt 都不跑，
        # 既是安全措施（不再给猜密码的机会），也避免被拿来消耗 CPU。
        if user is not None:
            await self._ensure_not_locked(user)

        if user is None or not verify_password(data.password, user.hashed_password):
            if user is not None:
                await self._record_login_failure(user)
            # 用户不存在和密码错误必须同一句话，否则就是账号枚举接口
            raise AuthError("用户名或密码错误")
        if not user.is_active:
            raise AuthError("账号已被禁用")

        await self._clear_login_failures(user)
        token, claims = create_access_token(
            user.id,
            extra={
                "username": user.username,
                "is_admin": user.is_admin,
                # 令牌版本号：与库里不一致即视为已吊销
                "ver": user.token_version,
            },
        )
        expires_in = claims["exp"] - claims["iat"]
        logger.info("用户登录：%s", user.username)
        return token, expires_in, user

    # ----------------------------- 登出 -----------------------------
    async def logout(self, token: str) -> None:
        """把当前令牌加入黑名单，TTL 设为令牌剩余有效期。"""
        claims = decode_token(token)
        await self.blacklist(claims)
        logger.info("用户登出，令牌已加入黑名单：jti=%s", claims.get("jti"))

    async def logout_all(self, user: User) -> None:
        """登出所有设备：令牌版本 +1，所有已签发的令牌立即失效。

        比"把所有 jti 加黑名单"靠谱得多 —— 服务端根本不知道用户签发过多少令牌，
        版本号只需要一个整数就能表达"这一代全废"。
        """
        user.token_version += 1
        await self.session.commit()
        logger.info(
            "用户 %s 已登出所有设备（token_version=%s）",
            user.username,
            user.token_version,
        )

    async def blacklist(self, claims: dict) -> None:
        jti = claims.get("jti")
        exp = claims.get("exp")
        if not jti or not exp:
            return
        remaining = int(exp - datetime.now(timezone.utc).timestamp())
        if remaining > 0:
            await self.cache.set(f"{BLACKLIST_PREFIX}{jti}", "1", ex=remaining)

    async def is_blacklisted(self, jti: str) -> bool:
        return await self.cache.get(f"{BLACKLIST_PREFIX}{jti}") is not None

    # --------------------------- 令牌校验 ---------------------------
    async def authenticate(self, token: str) -> User:
        claims = decode_token(token)
        if claims.get("type") != "access":
            raise AuthError("令牌类型不正确")
        jti = claims.get("jti", "")
        if jti and await self.is_blacklisted(jti):
            raise TokenRevokedError()

        user_id = claims.get("sub")
        if not user_id:
            raise AuthError("令牌缺少用户标识")
        try:
            uid = int(user_id)
        except (TypeError, ValueError) as exc:
            # sub 不是数字说明令牌是伪造/改过的。不兜底的话 ``int()`` 抛的
            # ValueError 会冒到全局 Exception 处理器变成 500，而不是 401。
            raise AuthError("令牌缺少用户标识") from exc
        user = await self.users.get(uid)
        if user is None:
            raise AuthError("用户不存在")
        # 版本号比对：改密码 / 重置密码 / 登出所有设备之后，旧令牌在这里被拒。
        # 老令牌没有 ver 字段时按 0 处理，所以"版本还是 0 的用户"不受影响。
        try:
            token_version = int(claims.get("ver", 0))
        except (TypeError, ValueError):
            token_version = -1
        if token_version != user.token_version:
            raise TokenRevokedError("登录状态已失效，请重新登录")
        if not user.is_active:
            raise AuthError("账号已被禁用")
        return user

    # --------------------------- 账号信息 ---------------------------
    async def update_profile(
        self, user: User, *, nickname: str | None = None, email: str | None = None
    ) -> User:
        if email and email != user.email:
            existing = await self.users.get_by_email(email)
            if existing is not None:
                raise ConflictError("邮箱已被使用")
            user.email = email
            # 换邮箱必须重新验证：否则"先验证 A 邮箱，再改成 B 邮箱"就绕过了验证
            user.email_verified_at = None
        if nickname is not None:
            user.nickname = nickname
        try:
            await self.session.commit()
        except IntegrityError as exc:
            # 与注册同理：两个用户同时把邮箱改成同一个值，查重窗口拦不住，
            # 由 users.email 的唯一约束兜底，转成 409 而不是 500。
            await self.session.rollback()
            raise ConflictError("邮箱已被使用") from exc
        return user

    async def change_password(self, user: User, old: str, new: str) -> None:
        if not verify_password(old, user.hashed_password):
            raise BusinessError("原密码不正确")
        if len(new) < 6:
            raise BusinessError("新密码长度不能少于 6 位")
        user.hashed_password = hash_password(new)
        # 关键：改完密码把旧令牌全废掉。用户改密码的动机往往是"令牌可能泄露了"，
        # 如果旧令牌还能用满 24 小时，这次改密码等于没改。
        user.token_version += 1
        await self.session.commit()
        logger.info("用户 %s 修改密码，已吊销全部旧令牌", user.username)

    # --------------------------- 找回密码 ---------------------------
    async def request_password_reset(self, email: str) -> None:
        """申请重置。**无论邮箱是否注册都静默成功**，响应完全一致。

        否则这个接口就是账号枚举器：返回"该邮箱未注册"等于告诉攻击者哪些邮箱能用。
        """
        # 配额先占：不存在的邮箱也走同一条路径，行为才一致
        await self.verification.consume_quota(email, PURPOSE_RESET)

        user = await self.users.get_by_email(email)
        if user is None:
            logger.info("找回密码：邮箱未注册，静默返回")
            return
        if user.email_verified_at is None:
            # 未验证的邮箱不发放验证码：注册时随手填别人的邮箱，
            # 若允许重置，等于把别人账号的密码交出去。
            logger.info("找回密码：邮箱未验证，静默返回 user_id=%s", user.id)
            return
        if not user.is_active:
            logger.info("找回密码：账号已禁用，静默返回 user_id=%s", user.id)
            return

        await self.verification.issue_and_send(
            email=email,
            purpose=PURPOSE_RESET,
            subject="【闲置交易】重置密码验证码",
            action_text="重置密码",
        )

    async def reset_password(self, email: str, code: str, new_password: str) -> None:
        user = await self.users.get_by_email(email)
        if user is None:
            # 与"验证码错误"同一个报错，避免通过报错差异判断邮箱是否注册
            raise BusinessError("验证码无效或已过期，请重新获取")
        await self.verification.verify(email=email, purpose=PURPOSE_RESET, code=code)
        user.hashed_password = hash_password(new_password)
        # 重置完把旧令牌全废掉：账号被盗时，攻击者手里的令牌必须一起失效
        user.token_version += 1
        await self.session.commit()
        logger.info("用户 %s 通过邮箱验证码重置密码，已吊销全部旧令牌", user.username)

    # --------------------------- 邮箱验证 ---------------------------
    async def request_email_verification(self, user: User) -> None:
        if user.email_verified_at is not None:
            raise BusinessError("邮箱已验证，无需重复验证")
        await self.verification.consume_quota(user.email, PURPOSE_VERIFY_EMAIL)
        await self.verification.issue_and_send(
            email=user.email,
            purpose=PURPOSE_VERIFY_EMAIL,
            subject="【闲置交易】邮箱验证码",
            action_text="验证邮箱",
        )

    async def verify_email(self, user: User, code: str) -> None:
        await self.verification.verify(
            email=user.email, purpose=PURPOSE_VERIFY_EMAIL, code=code
        )
        user.email_verified_at = utcnow()
        await self.session.commit()
        logger.info("用户 %s 邮箱验证通过", user.username)

    # --------------------------- 登录锁定 ---------------------------
    async def _ensure_not_locked(self, user: User) -> None:
        key = f"{LOGIN_FAIL_PREFIX}{user.id}"
        raw = await self.cache.get(key)
        if raw is None:
            return
        try:
            failures = int(raw)
        except (TypeError, ValueError):
            return
        if failures >= settings.ACCOUNT_LOCK_THRESHOLD:
            ttl = await self.cache.ttl(key)
            raise RateLimitError(
                "账号已被临时锁定，请稍后再试",
                data={"retry_after": max(ttl, 1)},
            )

    async def _record_login_failure(self, user: User) -> None:
        key = f"{LOGIN_FAIL_PREFIX}{user.id}"
        # 原子自增 + 首次设 TTL：否则进程在两次调用之间退出，
        # 这个计数永不归零，用户会被永久锁在账号外
        count = await self.cache.incr_with_ttl(key, settings.ACCOUNT_LOCK_SECONDS)
        if count >= settings.ACCOUNT_LOCK_THRESHOLD:
            logger.warning(
                "账号 %s 连续登录失败 %d 次，已锁定 %d 秒",
                user.username,
                count,
                settings.ACCOUNT_LOCK_SECONDS,
            )

    async def _clear_login_failures(self, user: User) -> None:
        await self.cache.delete(f"{LOGIN_FAIL_PREFIX}{user.id}")
