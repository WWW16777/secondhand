"""客户端 IP 解析。

限流、账号锁定、审计日志都要知道"请求从哪来"。取错 IP 的后果是双向的：
- 取到代理 IP → 全站共用一个桶，一个人能把所有人打成 429；
- 无条件信任 ``X-Forwarded-For`` → 客户端自己填一行头就能换 IP，限流等于没有。

所以默认不信任代理头，只有显式配置 ``TRUST_PROXY_HEADERS=true`` 才启用。
"""
from __future__ import annotations

from fastapi import Request

from app.core.config import settings


def client_ip_from_scope(scope: dict) -> str:
    if settings.TRUST_PROXY_HEADERS:
        headers = dict(scope.get("headers") or [])
        raw = headers.get(b"x-forwarded-for")
        if raw:
            # 取**最右侧**那个地址：它是离我们最近的一跳代理写进去的，
            # 客户端只能伪造左边的部分。取最左侧（很多教程那么写）等于允许伪造。
            candidate = raw.decode("latin-1").split(",")[-1].strip()
            if candidate:
                return candidate
    client = scope.get("client")
    if client:
        return client[0]
    return "unknown"


def client_ip(request: Request) -> str:
    return client_ip_from_scope(request.scope)
