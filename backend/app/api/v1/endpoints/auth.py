"""认证相关接口：注册 / 登录 / 登出 / 找回密码 / 邮箱验证。"""
from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends

from app.api.deps import CurrentUser, DbSession, get_bearer, rate_limit
from app.core.exceptions import BizError
from app.core.logging import get_logger
from app.core.response import ApiResponse
from app.infra.ratelimit import login_rate_limit
from app.schemas.user import (
    EmailVerifyIn,
    ForgotPasswordIn,
    LoginIn,
    ResetPasswordIn,
    TokenOut,
    UserOut,
    UserRegister,
)
from app.services.auth import AuthService
from app.services.converters import user_to_out

logger = get_logger(__name__)

router = APIRouter(prefix="/auth", tags=["认证授权"])


@router.post(
    "/register",
    response_model=ApiResponse[UserOut],
    summary="注册",
    dependencies=[Depends(rate_limit("register"))],
)
async def register(payload: UserRegister, session: DbSession) -> ApiResponse[UserOut]:
    user = await AuthService(session).register(payload)
    return ApiResponse.ok(user_to_out(user), message="注册成功")


@router.post(
    "/login",
    response_model=ApiResponse[TokenOut],
    summary="登录（获取 JWT）",
    dependencies=[Depends(login_rate_limit)],
)
async def login(payload: LoginIn, session: DbSession) -> ApiResponse[TokenOut]:
    token, expires_in, user = await AuthService(session).login(payload)
    return ApiResponse.ok(
        TokenOut(
            access_token=token,
            expires_in=expires_in,
            user=user_to_out(user),
        ),
        message="登录成功",
    )


@router.post("/logout", response_model=ApiResponse[dict], summary="登出（令牌加入黑名单）")
async def logout(
    session: DbSession,
    token: Annotated[str | None, Depends(get_bearer)],
) -> ApiResponse[dict]:
    if token:
        try:
            await AuthService(session).logout(token)
        except BizError:
            # 令牌本来就过期/无效时，登出仍然算成功：这个接口的目的是"让这张令牌
            # 失效"，一张已经失效的令牌没什么可拒绝的。否则前端在令牌过期后点
            # "退出登录"会收到 401，还得自己去清本地存储。
            logger.debug("登出时令牌已失效，按已登出处理")
    return ApiResponse.ok({"revoked": True}, message="已退出登录")


@router.post(
    "/logout-all",
    response_model=ApiResponse[dict],
    summary="登出所有设备（令牌版本 +1）",
)
async def logout_all(user: CurrentUser, session: DbSession) -> ApiResponse[dict]:
    await AuthService(session).logout_all(user)
    return ApiResponse.ok({"revoked_all": True}, message="已退出所有设备，请重新登录")


@router.get("/me", response_model=ApiResponse[UserOut], summary="获取当前登录用户")
async def me(user: CurrentUser) -> ApiResponse[UserOut]:
    return ApiResponse.ok(user_to_out(user))


# ----------------------------- 找回密码 -----------------------------
@router.post(
    "/password/forgot",
    response_model=ApiResponse[dict],
    summary="申请找回密码（发送邮箱验证码）",
    dependencies=[Depends(rate_limit("password_forgot"))],
)
async def forgot_password(
    payload: ForgotPasswordIn, session: DbSession
) -> ApiResponse[dict]:
    """**响应与邮箱是否存在无关**：未注册 / 未验证邮箱也返回同样的话。

    这是刻意的：如果返回"该邮箱未注册"，这个接口就成了账号枚举器。
    """
    await AuthService(session).request_password_reset(payload.email)
    return ApiResponse.ok(
        {"sent": True},
        message="如果该邮箱已注册并完成验证，验证码已发送，请查收",
    )


@router.post(
    "/password/reset",
    response_model=ApiResponse[dict],
    summary="用邮箱验证码重置密码（成功后旧令牌全部失效）",
    dependencies=[Depends(rate_limit("password_reset"))],
)
async def reset_password(payload: ResetPasswordIn, session: DbSession) -> ApiResponse[dict]:
    await AuthService(session).reset_password(
        payload.email, payload.code, payload.new_password
    )
    return ApiResponse.ok({"reset": True}, message="密码已重置，请用新密码登录")


# ----------------------------- 邮箱验证 -----------------------------
@router.post(
    "/email/send-code",
    response_model=ApiResponse[dict],
    summary="发送邮箱验证码（需登录）",
    dependencies=[Depends(rate_limit("email_verify"))],
)
async def send_email_code(user: CurrentUser, session: DbSession) -> ApiResponse[dict]:
    await AuthService(session).request_email_verification(user)
    return ApiResponse.ok({"sent": True}, message="验证码已发送，请查收邮箱")


@router.post(
    "/email/verify",
    response_model=ApiResponse[UserOut],
    summary="提交邮箱验证码（需登录）",
    dependencies=[Depends(rate_limit("email_verify"))],
)
async def verify_email(
    payload: EmailVerifyIn, user: CurrentUser, session: DbSession
) -> ApiResponse[UserOut]:
    await AuthService(session).verify_email(user, payload.code)
    return ApiResponse.ok(user_to_out(user), message="邮箱验证成功")
