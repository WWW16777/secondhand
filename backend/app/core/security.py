"""密码哈希与 JWT 令牌。

- 密码：bcrypt 加盐哈希
- 令牌：HS256 签名的 JWT，携带 jti（用于黑名单失效）与 sub（用户 id）
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import bcrypt
import jwt

from app.core.config import settings
from app.core.exceptions import (  # noqa: F401
    BusinessError,
    TokenExpiredError,
    TokenInvalidError,
)

# bcrypt 的 Blowfish 实现只吃前 72 字节，超长时库直接抛 ValueError（>=5.0）。
# 注意 72 量的是 **UTF-8 字节**，不是字符：一个汉字占 3 字节。
MAX_PASSWORD_BYTES = 72


# ----------------------------- 密码 -----------------------------
def hash_password(raw: str) -> str:
    # 兜底：任何内部调用方（注册、改密码、种子脚本、未来的 CLI）越界都不会变成 500
    if len(raw.encode("utf-8")) > MAX_PASSWORD_BYTES:
        raise BusinessError(
            f"密码不能超过 {MAX_PASSWORD_BYTES} 字节（一个汉字占 3 字节，约 24 个汉字）"
        )
    return bcrypt.hashpw(raw.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")


def verify_password(raw: str, hashed: str) -> bool:
    try:
        return bcrypt.checkpw(raw.encode("utf-8"), hashed.encode("utf-8"))
    except (ValueError, TypeError):
        return False


# ----------------------------- JWT -----------------------------
def create_access_token(
    subject: str | int,
    *,
    extra: dict[str, Any] | None = None,
    expires_minutes: int | None = None,
) -> tuple[str, dict[str, Any]]:
    """签发 access token，返回 (token, claims)。"""
    now = datetime.now(timezone.utc)
    expire_minutes = expires_minutes or settings.ACCESS_TOKEN_EXPIRE_MINUTES
    claims: dict[str, Any] = {
        "sub": str(subject),
        "jti": uuid.uuid4().hex,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=expire_minutes)).timestamp()),
        "type": "access",
        **(extra or {}),
    }
    token = jwt.encode(claims, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)
    return token, claims


def decode_token(token: str) -> dict[str, Any]:
    """解析并校验 token，失败抛出对应业务异常。"""
    try:
        return jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
            # 强制要求三个关键 claim：``exp`` 缺失时 PyJWT 默认**不校验过期**
            # （等于签发一张永久令牌），``jti`` 缺失会让黑名单失效，
            # ``sub`` 缺失则拿不到用户。宁可当无效令牌。
            options={"require": ["exp", "jti", "sub"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise TokenExpiredError() from exc
    except jwt.PyJWTError as exc:
        raise TokenInvalidError(f"令牌无效：{exc}") from exc
