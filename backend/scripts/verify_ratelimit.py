"""验证限流确实由真实 Redis 驱动（滑动窗口 + 端点策略）。

需要后端以**默认限流配置**运行（全局 60 次/60 秒，登录 10 次/60 秒）。

用法（先起好后端服务）：:

    cd backend
    python scripts/verify_ratelimit.py                 # 默认 http://127.0.0.1:8000
    python scripts/verify_ratelimit.py http://127.0.0.1:8001

注意：脚本会打满限流窗口，之后需等一个窗口（≤60 秒）才能恢复。

改造后与旧脚本的三处差异：
1. 计数从 ``INCR`` 的字符串值变成了 ZSET（滑动窗口），断言用 ``ZCARD``；
2. ``/health`` 已被排除在限流之外，探针接口换成商品分类统计；
3. 新增"``/health`` 不吃配额"的显式断言 —— 这正是之前 K8s 探活会打满配额的问题。
"""
from __future__ import annotations

import asyncio
import os
import sys
import time

import httpx
import redis.asyncio as aioredis

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
REDIS_URL = os.environ.get("REDIS_URL") or "redis://127.0.0.1:6379/0"

# 被全局限流覆盖的探针接口：公开、便宜、不写库
PROBE = "/api/v1/products/meta/categories"

_ok = 0
_fail = 0
_rds = None


def check(label: str, cond: bool, extra: str = "") -> None:
    global _ok, _fail
    if cond:
        _ok += 1
        print(f"  [OK]   {label} {extra}")
    else:
        _fail += 1
        print(f"  [FAIL] {label} {extra}")


async def purge(pattern: str = "rl:*") -> None:
    for k in [k async for k in _rds.scan_iter(match=pattern, count=200)]:
        await _rds.delete(k)


async def main() -> int:
    global _rds
    _rds = aioredis.from_url(REDIS_URL, decode_responses=True)
    await purge()
    print("（已清空 rl:* 键，从零开始）\n")

    async with httpx.AsyncClient(base_url=BASE, timeout=15) as c:
        print("--- A. 全局限流（默认 60 次 / 60 秒，按客户端 IP） ---")
        ok_count = 0
        reject = 0
        first_429 = None
        for i in range(1, 85):
            r = await c.get(PROBE)
            if r.status_code == 200:
                ok_count += 1
            elif r.status_code == 429:
                reject += 1
                if first_429 is None:
                    first_429 = i
        print(f"         第 1~84 次: 200×{ok_count}  429×{reject}")
        check("阈值内全部放行", ok_count == 60, f"(通过 {ok_count} 次)")
        check("首次 429 出现在第 61 次", first_429 == 61, f"(first_429={first_429})")
        check("超出部分全部被拒", reject == 24, f"(被拒 {reject} 次)")

        keys = [k async for k in _rds.scan_iter(match="rl:global:*", count=100)]
        check("Redis 存在 rl:global:* 计数键", len(keys) == 1, f"keys={keys}")
        if keys:
            zcard = await _rds.zcard(keys[0])
            ttl = await _rds.ttl(keys[0])
            # 只统计被放行的请求：被拒的请求不写入窗口
            check("窗口内成员数 = 60（只记放行）", zcard == 60, f"(zcard={zcard})")
            check("计数键自动过期（滑动窗口）", 0 < ttl <= 60, f"(ttl={ttl})")

        r = await c.get(PROBE)
        b = r.json()
        check("429 仍是统一信封 code=42900", b.get("code") == 42900, f"({b})")
        check("429 带 retry-after 头", r.headers.get("retry-after") is not None,
              f"(retry-after={r.headers.get('retry-after')}s)")

        print("\n         /health 必须不占配额（K8s 探活每 10 秒一次）")
        health_codes = [(await c.get("/health")).status_code for _ in range(70)]
        check("/health 连打 70 次全部 200（已排除在限流外）",
              health_codes == [200] * 70,
              f"(唯一值={sorted(set(health_codes))})")

        print("\n         等待滑动窗口过期（≤65 秒）验证计数自动重置……")
        deadline = time.time() + 65
        reset_ok = False
        while time.time() < deadline:
            await asyncio.sleep(3)
            if (await c.get(PROBE)).status_code == 200:
                reset_ok = True
                break
        check("窗口过期后请求恢复放行", reset_ok)

        print("\n--- B. 登录接口更严格的限流（默认 10 次 / 60 秒） ---")
        await purge()
        codes = []
        for _ in range(13):
            r = await c.post("/api/v1/auth/login",
                             json={"username": "ratelimit_probe", "password": "wrong"})
            codes.append(r.status_code)
        print(f"         13 次错误登录状态码: {codes}")
        check("前 10 次 401（账号不存在，限流放行）", codes[:10] == [401] * 10)
        check("第 11 次起 429（登录限流生效）", codes[10:] == [429, 429, 429])

        lk = [k async for k in _rds.scan_iter(match="rl:login:*", count=100)]
        check("Redis 存在 rl:login:<ip>:<username> 键", len(lk) == 1, f"keys={lk}")
        if lk:
            check("登录窗口成员数 = 10", await _rds.zcard(lk[0]) == 10,
                  f"(zcard={await _rds.zcard(lk[0])})")

        print("\n--- C. 服务仍按真实中间件运行 ---")
        await purge()
        r = await c.get("/health")
        b = r.json()
        check("健康检查恢复正常", r.status_code == 200 and b["code"] == 0)
        check("infra 仍是真实实现",
              "Redis" in b["data"]["infra"] and "Kafka" in b["data"]["infra"])
        check("健康检查包含三个依赖",
              all(k in b["data"] for k in ("database", "cache", "broker")),
              f"(keys={sorted(b['data'])})")

    await _rds.aclose()
    print("\n" + "=" * 62)
    print(f"结果：{_ok} 通过 / {_fail} 失败")
    print("=" * 62)
    return _fail


sys.exit(asyncio.run(main()))
