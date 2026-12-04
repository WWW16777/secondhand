"""统一异常体系。

所有业务异常继承 ``BizError``，携带业务码 code / HTTP 状态码 http_status，
由 main.py 中注册的全局异常处理器统一转换成标准的响应体。
"""
from __future__ import annotations

from typing import Any


class ErrorCode:
    """业务错误码字典（0 表示成功）。"""

    OK = 0
    # 4xxxx 客户端错误
    PARAM_ERROR = 42200
    AUTH_REQUIRED = 40100
    TOKEN_EXPIRED = 40101
    TOKEN_INVALID = 40102
    TOKEN_REVOKED = 40103
    FORBIDDEN = 40300
    NOT_FOUND = 40400
    CONFLICT = 40900
    RATE_LIMITED = 42900
    PAYLOAD_TOO_LARGE = 41300
    UNSUPPORTED_MEDIA_TYPE = 41500
    # 5xxxx 服务端错误
    INTERNAL_ERROR = 50000
    INFRA_ERROR = 50010
    SERVICE_UNAVAILABLE = 50300


class BizError(Exception):
    """业务异常基类。"""

    code: int = ErrorCode.INTERNAL_ERROR
    message: str = "服务器内部错误"
    http_status: int = 500

    def __init__(self,message: str | None = None,*,code: int | None = None,data: Any = None,) -> None:
        self.message = message or self.message
        if code is not None:
            self.code = code
        self.data = data
        super().__init__(self.message)


class ParamError(BizError):
    code = ErrorCode.PARAM_ERROR
    message = "参数校验失败"
    http_status = 422


class BusinessError(BizError):
    """违反业务规则的通用错误（HTTP 400）。"""

    code = 40000
    message = "业务处理失败"
    http_status = 400


class AuthError(BizError):
    code = ErrorCode.AUTH_REQUIRED
    message = "未登录或登录状态无效"
    http_status = 401


class TokenExpiredError(AuthError):
    code = ErrorCode.TOKEN_EXPIRED
    message = "登录已过期，请重新登录"


class TokenInvalidError(AuthError):
    code = ErrorCode.TOKEN_INVALID
    message = "无效的令牌"


class TokenRevokedError(AuthError):
    code = ErrorCode.TOKEN_REVOKED
    message = "令牌已失效，请重新登录"


class ForbiddenError(BizError):
    code = ErrorCode.FORBIDDEN
    message = "没有权限执行该操作"
    http_status = 403


class NotFoundError(BizError):
    code = ErrorCode.NOT_FOUND
    message = "资源不存在"
    http_status = 404


class ConflictError(BizError):
    code = ErrorCode.CONFLICT
    message = "资源冲突"
    http_status = 409


class RateLimitError(BizError):
    code = ErrorCode.RATE_LIMITED
    message = "请求过于频繁，请稍后再试"
    http_status = 429


class PayloadTooLargeError(BizError):
    code = ErrorCode.PAYLOAD_TOO_LARGE
    message = "文件过大"
    http_status = 413


class UnsupportedMediaTypeError(BizError):
    code = ErrorCode.UNSUPPORTED_MEDIA_TYPE
    message = "不支持的文件类型"
    http_status = 415


class InfraError(BizError):
    code = ErrorCode.INFRA_ERROR
    message = "依赖的中间件不可用"
    http_status = 503
