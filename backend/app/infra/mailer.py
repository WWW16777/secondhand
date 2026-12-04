"""邮件发送适配层。

和缓存 / 消息队列同一套思路：业务层只依赖 ``MailBackend`` 接口，当前唯一实现是 SMTP。
**不做"控制台打印验证码"的假实现** —— 那样本地永远绿、换个环境就发不出信，
属于本项目刻意排除的"静默降级"。本地开发用 MailHog（compose 里的 mailhog 服务），
它是真 SMTP，只是不真的投递到互联网。
"""
from __future__ import annotations

import abc
from email.message import EmailMessage

from app.core.config import settings
from app.core.exceptions import InfraError
from app.core.logging import get_logger

logger = get_logger(__name__)


class MailBackend(abc.ABC):
    name: str = "mail"

    @abc.abstractmethod
    async def send(self, *, to: str, subject: str, body: str) -> None: ...


class SmtpMailBackend(MailBackend):
    name = "smtp"

    async def send(self, *, to: str, subject: str, body: str) -> None:
        import aiosmtplib

        message = EmailMessage()
        message["From"] = settings.SMTP_FROM
        message["To"] = to
        message["Subject"] = subject
        message.set_content(body)

        try:
            await aiosmtplib.send(
                message,
                hostname=settings.SMTP_HOST,
                port=settings.SMTP_PORT,
                username=settings.SMTP_USER or None,
                password=settings.SMTP_PASSWORD or None,
                start_tls=settings.SMTP_START_TLS,
                timeout=settings.SMTP_TIMEOUT_SECONDS,
            )
        except Exception as exc:  # noqa: BLE001
            # 邮件是"找回密码"链路的硬依赖：发不出去必须让调用方知道，
            # 否则用户会盯着一个永远收不到验证码的页面。
            logger.error("邮件发送失败 to=%s：%s", _mask(to), exc)
            raise InfraError("邮件服务暂时不可用，请稍后再试") from exc
        logger.info("邮件已提交 SMTP：to=%s subject=%s", _mask(to), subject)


def _mask(email: str) -> str:
    """日志里不打完整邮箱（PII）。a***@example.com"""
    local, _, domain = email.partition("@")
    if not domain:
        return "***"
    head = local[:1] if local else ""
    return f"{head}***@{domain}"


_mailer: MailBackend | None = None


def get_mailer() -> MailBackend:
    global _mailer
    if _mailer is None:
        _mailer = SmtpMailBackend()
    return _mailer
