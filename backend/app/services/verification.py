"""邮箱验证码：生成、限频、校验、一次性消费。

找回密码和邮箱验证共用这一套，区别只在 ``purpose`` 前缀 —— 两个场景的码不能串用，
否则"验证邮箱"的码能拿去重置密码。

存储选 Redis 而不是数据库，理由：
1. 天然 TTL，过期即消失，不用写清理任务；
2. "只能用一次"靠 ``DEL`` 实现，比库里加 ``used_at`` 列再判重更直接；
3. 验证码是高频短命数据，不值得污染业务表。
"""
from __future__ import annotations

import hmac
import secrets

from app.core.config import settings
from app.core.exceptions import BusinessError, RateLimitError
from app.core.logging import get_logger
from app.infra.cache import CacheBackend, get_cache
from app.infra.mailer import MailBackend, get_mailer

logger = get_logger(__name__)

PURPOSE_RESET = "reset"
PURPOSE_VERIFY_EMAIL = "verify_email"

CODE_PREFIX = "auth:code:"
ATTEMPT_PREFIX = "auth:code:try:"
SENT_PREFIX = "auth:code:sent:"
HOUR_PREFIX = "auth:code:hour:"

HOURLY_SEND_LIMIT = 5


class VerificationService:
    def __init__(
        self,
        cache: CacheBackend | None = None,
        mailer: MailBackend | None = None,
    ) -> None:
        self.cache = cache or get_cache()
        self.mailer = mailer or get_mailer()

    # --------------------------- 发送配额 ---------------------------
    async def consume_quota(self, email: str, purpose: str) -> None:
        """检查"冷却时间"和"每小时上限"，通过则占掉一次名额。

        **不管邮箱是否存在都要调用**：如果只在用户存在时才限频，攻击者就能用
        响应差异判断哪些邮箱已注册（枚举漏洞）。
        """
        sent_key = f"{SENT_PREFIX}{purpose}:{email}"
        # SET NX 的返回值就是"是否抢到"，天然实现冷却窗口，不需要两次往返
        if not await self.cache.set(
            sent_key, "1", ex=settings.AUTH_CODE_RESEND_SECONDS, nx=True
        ):
            ttl = await self.cache.ttl(sent_key)
            raise RateLimitError(
                "验证码发送过于频繁，请稍后再试",
                data={"retry_after": max(ttl, 1)},
            )

        hour_key = f"{HOUR_PREFIX}{purpose}:{email}"
        # 原子自增 + 首次设 TTL：分两步写，中间崩掉这个 key 就永久不过期，
        # 该邮箱会被"每小时上限"永久封死
        count = await self.cache.incr_with_ttl(hour_key, 3600)
        if count > HOURLY_SEND_LIMIT:
            raise RateLimitError(
                "该邮箱本小时获取验证码次数已达上限，请稍后再试",
                data={"retry_after": max(await self.cache.ttl(hour_key), 1)},
            )

    # --------------------------- 生成与发送 ---------------------------
    async def issue_and_send(
        self,
        *,
        email: str,
        purpose: str,
        subject: str,
        action_text: str,
    ) -> None:
        """生成 6 位码、写 Redis（覆盖旧码）、发邮件。

        调用前必须先 ``consume_quota``：配额被占掉之后再发信，才不会出现
        "发信失败但没限频"这种可以被反复触发的口子。
        """
        code = f"{secrets.randbelow(1_000_000):06d}"
        await self.cache.set(
            self._code_key(email, purpose), code, ex=settings.AUTH_CODE_TTL_SECONDS
        )
        # 新码作废旧码的尝试次数，否则上一轮的失败次数会带到这一轮
        await self.cache.delete(self._attempt_key(email, purpose))

        minutes = max(settings.AUTH_CODE_TTL_SECONDS // 60, 1)
        body = (
            f"您好，\n\n"
            f"您正在进行「{action_text}」，验证码是：\n\n"
            f"    {code}\n\n"
            f"验证码 {minutes} 分钟内有效，且只能使用一次。\n"
            f"如果不是您本人操作，请忽略本邮件，您的密码不会被修改。\n"
        )
        await self.mailer.send(to=email, subject=subject, body=body)
        logger.info("验证码已发送：purpose=%s", purpose)

    # ----------------------------- 校验 -----------------------------
    async def verify(self, *, email: str, purpose: str, code: str) -> None:
        stored = await self.cache.get(self._code_key(email, purpose))
        if not stored:
            raise BusinessError("验证码无效或已过期，请重新获取")

        attempt_key = self._attempt_key(email, purpose)
        # 尝试次数与验证码同寿命，同样必须原子自增 + 设 TTL
        attempts = await self.cache.incr_with_ttl(
            attempt_key, settings.AUTH_CODE_TTL_SECONDS
        )
        if attempts > settings.AUTH_CODE_MAX_ATTEMPTS:
            # 尝试次数超限：连码一起删掉，逼迫重新获取（防在线暴力猜码）
            await self.cache.delete(self._code_key(email, purpose), attempt_key)
            raise BusinessError("验证码错误次数过多，请重新获取")

        if not hmac.compare_digest(stored, code):
            raise BusinessError("验证码不正确")

        # 一次性：校验通过立刻删除，同一个码不能重置两次密码
        await self.cache.delete(self._code_key(email, purpose), attempt_key)

    # ----------------------------- 内部 -----------------------------
    @staticmethod
    def _code_key(email: str, purpose: str) -> str:
        return f"{CODE_PREFIX}{purpose}:{email}"

    @staticmethod
    def _attempt_key(email: str, purpose: str) -> str:
        return f"{ATTEMPT_PREFIX}{purpose}:{email}"
