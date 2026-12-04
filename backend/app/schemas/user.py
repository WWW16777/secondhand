"""用户相关的请求 / 响应模型。"""
from __future__ import annotations

import re
from datetime import datetime

from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator

from app.core.security import MAX_PASSWORD_BYTES

# 用户名是登录标识，只收 ASCII：中文/全角/西里尔字母能通过 str.isalnum()，
# 但会带来「视觉等价字符注册两个账号」的冒充空间。
_USERNAME_PATTERN = re.compile(r"[A-Za-z0-9_]+")
_PASSWORD_BYTES_HINT = f"密码不能超过 {MAX_PASSWORD_BYTES} 字节（一个汉字占 3 字节，约 24 个汉字）"


def _check_password_bytes(v: str) -> str:
    if len(v.encode("utf-8")) > MAX_PASSWORD_BYTES:
        raise ValueError(_PASSWORD_BYTES_HINT)
    return v


class UserRegister(BaseModel):
    username: str = Field(min_length=3, max_length=50, description="用户名")
    email: EmailStr = Field(description="邮箱")
    password: str = Field(min_length=6, max_length=64, description="密码（≤72 字节）")
    nickname: str | None = Field(default=None, max_length=50)

    @field_validator("username")
    @classmethod
    def username_charset(cls, v: str) -> str:
        if not _USERNAME_PATTERN.fullmatch(v):
            raise ValueError("用户名只能包含字母、数字和下划线")
        return v

    @field_validator("password")
    @classmethod
    def password_bytes(cls, v: str) -> str:
        # max_length=64 量字符、bcrypt 限 72 字节，两者不是一回事：
        # 64 个汉字 = 192 字节，会绕过 max_length 直接打到 bcrypt 抛 ValueError。
        return _check_password_bytes(v)


class PasswordChange(BaseModel):
    old_password: str = Field(min_length=1)
    new_password: str = Field(min_length=6, max_length=64, description="新密码（≤72 字节）")

    @field_validator("new_password")
    @classmethod
    def new_password_bytes(cls, v: str) -> str:
        return _check_password_bytes(v)


class UserUpdate(BaseModel):
    nickname: str | None = Field(default=None, max_length=50)
    email: EmailStr | None = None


class ForgotPasswordIn(BaseModel):
    """申请找回密码。只有邮箱，不暴露账号是否存在。"""

    email: EmailStr = Field(description="注册时使用的邮箱")


class ResetPasswordIn(BaseModel):
    """用验证码重置密码。"""

    email: EmailStr
    code: str = Field(min_length=6, max_length=6, pattern=r"^\d{6}$", description="6 位数字验证码")
    new_password: str = Field(min_length=6, max_length=64, description="新密码（≤72 字节）")

    @field_validator("new_password")
    @classmethod
    def new_password_bytes(cls, v: str) -> str:
        return _check_password_bytes(v)


class EmailVerifyIn(BaseModel):
    code: str = Field(min_length=6, max_length=6, pattern=r"^\d{6}$")


class UserActiveUpdate(BaseModel):
    """管理员启用 / 禁用账号的请求体。"""

    is_active: bool


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    username: str
    email: str
    nickname: str
    email_verified: bool = False
    is_admin: bool
    is_active: bool
    created_at: datetime


class LoginIn(BaseModel):
    username: str = Field(description="用户名或邮箱")
    password: str


class TokenOut(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int = Field(description="有效期（秒）")
    user: UserOut
