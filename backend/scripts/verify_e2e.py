"""端到端验收测试（HTTP 层 + Redis 侧证据）。

与 pytest 的分工：
- ``pytest`` 覆盖业务逻辑与状态机（用独立测试库 + 独立 Redis 库号）
- **本脚本**打的是**正在跑的服务**，除了接口行为，还去 Redis 里核对副作用证据：
  缓存键与 TTL、精确失效（只删受影响的详情键、列表整体失效）、
  分布式锁的获取与释放、Kafka 消费者异步写站内信、消费幂等键、JWT 黑名单
  —— 这些只有连着真实中间件才验得了。

脚本会自己管理限流额度（定期清 ``rl:*``），所以**用默认限流配置也能跑通**。

用法（先起好后端服务）：:

    cd backend
    python scripts/verify_e2e.py                 # 默认 http://127.0.0.1:8000
    python scripts/verify_e2e.py http://127.0.0.1:8001
"""
from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone

import httpx
import redis.asyncio as aioredis

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
REDIS_URL = os.environ.get("REDIS_URL") or "redis://127.0.0.1:6379/0"

# 只清理本项目的键前缀，不用 flushdb（避免误伤同一 Redis 实例上的其它项目）
CLEAN_PREFIXES = (
    "rl:",
    "product:",
    "lock:",
    "event:handled:",
    "jwt:blacklist:",
    "login:fail:",
    "auth:code:",
)

_ok = 0
_fail = 0
_rds = None
_req_count = 0


def check(label: str, cond: bool, extra: str = "") -> bool:
    global _ok, _fail
    if cond:
        _ok += 1
        print(f"  [OK]   {label} {extra}")
    else:
        _fail += 1
        print(f"  [FAIL] {label} {extra}")
    return bool(cond)


async def purge(*prefixes: str) -> int:
    """按前缀定点删除，返回删除的键数量。"""
    deleted = 0
    for prefix in prefixes or CLEAN_PREFIXES:
        keys = [k async for k in _rds.scan_iter(match=f"{prefix}*", count=200)]
        if keys:
            deleted += int(await _rds.delete(*keys))
    return deleted


async def _on_request(_request: httpx.Request) -> None:
    """每 20 个请求清一次限流计数，保证测试自身不会撞上限流。"""
    global _req_count
    _req_count += 1
    if _req_count % 20 == 0:
        await purge("rl:")


def body(resp: httpx.Response) -> dict:
    try:
        return resp.json()
    except Exception:
        return {"code": -1, "message": resp.text[:120], "data": None}


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


async def login(c: httpx.AsyncClient, username: str, password: str) -> str:
    r = await c.post("/api/v1/auth/login", json={"username": username, "password": password})
    b = body(r)
    if b.get("code") != 0:
        raise SystemExit(f"登录失败 {username}: {r.status_code} {b}")
    return b["data"]["access_token"]


async def main() -> int:
    global _rds
    _rds = aioredis.from_url(REDIS_URL, decode_responses=True)
    n = await purge()
    print(f"（已清理本项目遗留的 {n} 个 Redis 键，断言从零开始）\n")

    async with httpx.AsyncClient(
        base_url=BASE, timeout=30, event_hooks={"request": [_on_request]}
    ) as c:
        # ---------------- A. 基础 ----------------
        print("--- A. 基础与统一响应信封 ---")
        r = await c.get("/health")
        b = body(r)
        check("健康检查 200 且 code=0", r.status_code == 200 and b["code"] == 0)
        check("infra 显示真实中间件",
              "Redis" in b["data"]["infra"] and "Kafka" in b["data"]["infra"],
              f'({b["data"]["infra"]})')
        check("数据库连通", b["data"]["database"] is True)
        check("缓存连通", b["data"]["cache"] is True)
        check("消息队列连通", b["data"]["broker"] is True)

        r = await c.get("/api/v1/orders")
        check("未带 token 访问订单 → 401", r.status_code == 401, f"({r.status_code})")

        # ---------------- B. 认证 ----------------
        print("\n--- B. 登录与 JWT 黑名单（Redis） ---")
        alice = await login(c, "alice", "123456")
        bob = await login(c, "bob", "123456")
        admin = await login(c, "admin", "admin123")
        r = await c.get("/api/v1/auth/me", headers=auth(alice))
        b = body(r)
        check("GET /auth/me 返回 alice", b["code"] == 0 and b["data"]["username"] == "alice")

        tmp = await login(c, "bob", "123456")
        r = await c.post("/api/v1/auth/logout", headers=auth(tmp))
        check("登出 200", body(r)["code"] == 0)
        bl_keys = [k async for k in _rds.scan_iter(match="jwt:blacklist:*", count=100)]
        check("登出把 jti 写进 Redis 黑名单", len(bl_keys) >= 1, f"keys={bl_keys[:1]}")
        r = await c.get("/api/v1/auth/me", headers=auth(tmp))
        check("已登出的 token 再访问 → 401", r.status_code == 401, f"({r.status_code})")

        # ---------------- C. 商品缓存 + JSONB 标签 ----------------
        print("\n--- C. 商品列表缓存 / JSONB 标签（Redis + PG） ---")
        r = await c.get("/api/v1/products", params={"page_size": 5})
        b = body(r)
        check("商品列表 200", b["code"] == 0 and b["data"]["total"] >= 6,
              f'(total={b["data"]["total"]})')
        list_keys = [k async for k in _rds.scan_iter(match="product:list:*", count=100)]
        check("首次查询后 Redis 出现 product:list:* 缓存键", len(list_keys) >= 1,
              f"keys={list_keys[:1]}")
        ttl = await _rds.ttl(list_keys[0]) if list_keys else -2
        check("缓存带 TTL 自动过期", 0 < ttl <= 30, f"(ttl={ttl})")

        r = await c.get("/api/v1/products", params={"tag": "九成新"})
        check("JSONB 标签筛选 tags ? '九成新' → 2 条",
              body(r)["data"]["total"] == 2, f'(total={body(r)["data"]["total"]})')
        r = await c.get("/api/v1/products", params={"tag": "根本不存在的标签"})
        check("不存在的标签 → 0 条（不误命中）", body(r)["data"]["total"] == 0)
        r = await c.get("/api/v1/products", params={"category": "数码"})
        check("按分类过滤命中 2 条", body(r)["data"]["total"] == 2)
        r = await c.get("/api/v1/products/meta/categories")
        check("分类统计 200", body(r)["code"] == 0)

        print("\n--- D. 写操作 → 缓存失效 ---")
        r = await c.post(
            "/api/v1/products", headers=auth(alice),
            json={"title": "真实中间件验证商品", "description": "e2e", "price": 199.0,
                  "category": "数码", "tags": ["e2e", "验证"], "stock": 2},
        )
        b = body(r)
        check("发布商品成功", b["code"] == 0, f'({b.get("message")})')
        pid = b["data"]["id"]
        left = [k async for k in _rds.scan_iter(match="product:*", count=100)]
        check("写操作后商品缓存全部失效（此时只存在列表键）", len(left) == 0, f"剩余={left}")

        r = await c.get(f"/api/v1/products/{pid}")
        check("商品详情 200", body(r)["code"] == 0)
        dk = [k async for k in _rds.scan_iter(match=f"product:detail:{pid}", count=10)]
        check("detail 缓存键已生成", len(dk) == 1)

        # 再造一个"旁观商品"的详情缓存，用来验证精确失效不会殃及无辜
        listing = body(await c.get("/api/v1/products", params={"page_size": 10}))["data"]["items"]
        bystander = next(it["id"] for it in listing if it["id"] != pid)
        await c.get(f"/api/v1/products/{bystander}")
        keep_key = f"product:detail:{bystander}"
        check("旁观商品详情缓存已建立",
              len([k async for k in _rds.scan_iter(match=keep_key, count=10)]) == 1)

        r = await c.patch(f"/api/v1/products/{pid}", headers=auth(alice), json={"price": 188.0})
        check("编辑商品 200", body(r)["data"]["price"] == 188.0)

        detail_left = {k async for k in _rds.scan_iter(match="product:detail:*", count=100)}
        check("精确失效：被改商品的详情键已删除",
              f"product:detail:{pid}" not in detail_left, f"剩余={sorted(detail_left)}")
        check("精确失效：未受影响商品的详情键保留",
              keep_key in detail_left, f"剩余={sorted(detail_left)}")
        list_left = [k async for k in _rds.scan_iter(match="product:list:*", count=100)]
        check("列表缓存整体失效（列表键无法精确枚举，只能整体删）",
              len(list_left) == 0, f"剩余={list_left}")

        # ---------------- E. 订单状态机 ----------------
        print("\n--- E. 订单状态机 + 分布式锁释放 ---")
        r = await c.post("/api/v1/products", headers=auth(alice),
                         json={"title": "状态机验证商品", "price": 88.0, "stock": 1,
                               "category": "其他"})
        pid2 = body(r)["data"]["id"]

        r = await c.post("/api/v1/orders", headers=auth(bob),
                         json={"product_id": pid2, "remark": "e2e"})
        b = body(r)
        check("下单成功", b["code"] == 0 and b["data"]["status"] == "pending_payment")
        oid = b["data"]["id"]

        lock_keys = [k async for k in _rds.scan_iter(match="lock:*", count=100)]
        check("临界区结束后分布式锁已释放（无 lock: 残留）", len(lock_keys) == 0,
              f"残留={lock_keys}")

        r = await c.post(f"/api/v1/orders/{oid}/ship", headers=auth(alice), json={})
        check("未付款就发货 → 409 非法流转", r.status_code == 409, f"({r.status_code})")
        r = await c.post(f"/api/v1/orders/{oid}/pay", headers=auth(bob), json={})
        check("模拟支付 → paid", body(r)["data"]["status"] == "paid")
        r = await c.post(f"/api/v1/orders/{oid}/ship", headers=auth(alice), json={})
        check("卖家发货 → shipped", body(r)["data"]["status"] == "shipped")
        r = await c.post(f"/api/v1/orders/{oid}/complete", headers=auth(bob), json={})
        check("买家确认收货 → completed", body(r)["data"]["status"] == "completed")

        r = await c.get(f"/api/v1/orders/{oid}", headers=auth(bob))
        b = body(r)
        check("订单详情含状态流转审计日志", b["code"] == 0 and len(b["data"]["logs"]) >= 4,
              f'(logs={len(b["data"]["logs"])})')
        r = await c.get("/api/v1/orders", headers=auth(alice), params={"role": "seller"})
        check("卖家视角订单列表 200", body(r)["data"]["total"] >= 1)

        # ---------------- F. Kafka → 站内信 ----------------
        print("\n--- F. Kafka 异步通知 → 站内信 ---")
        msgs: list[dict] = []
        for attempt in range(12):
            r = await c.get("/api/v1/messages", headers=auth(alice), params={"page_size": 20})
            msgs = body(r)["data"]["items"]
            if len(msgs) >= 4:
                break
            await asyncio.sleep(1.0)
        check("消费者把订单事件写成了站内信", len(msgs) >= 4,
              f"(共 {len(msgs)} 条, 轮询 {attempt + 1} 次)")
        print("         站内信标题: " + " | ".join(m["title"] for m in msgs[:4]))
        check("包含订单类通知", any("付款" in m["title"] or "订单" in m["title"] for m in msgs))

        idem = [k async for k in _rds.scan_iter(match="event:handled:*", count=200)]
        check("Redis 存在消费幂等键 event:handled:*", len(idem) >= 1, f"(共 {len(idem)} 个)")

        r = await c.get("/api/v1/messages/unread-count", headers=auth(alice))
        unread = body(r)["data"]["unread"]
        check("未读数量 > 0", unread > 0, f"(unread={unread})")
        r = await c.post(f'/api/v1/messages/{msgs[0]["id"]}/read', headers=auth(alice))
        check("标记单条已读 200", body(r)["code"] == 0)

        # ---------------- G. 取消订单释放库存 ----------------
        print("\n--- G. 取消订单 → 库存释放 ---")
        r = await c.post("/api/v1/products", headers=auth(alice),
                         json={"title": "取消验证商品", "price": 66.0, "stock": 1,
                               "category": "其他"})
        pid3 = body(r)["data"]["id"]
        r = await c.post("/api/v1/orders", headers=auth(bob), json={"product_id": pid3})
        oid2 = body(r)["data"]["id"]
        r = await c.post(f"/api/v1/orders/{oid2}/cancel", headers=auth(bob),
                         json={"remark": "不想要了"})
        check("取消订单 200", body(r)["data"]["status"] == "cancelled")
        r = await c.get(f"/api/v1/products/{pid3}")
        b = body(r)
        check("库存释放回 1 且回到在售",
              b["data"]["stock"] == 1 and b["data"]["status"] == "on_sale",
              f'(stock={b["data"]["stock"]}, status={b["data"]["status"]})')

        # ---------------- H. 权限 ----------------
        print("\n--- H. 管理员权限 ---")
        r = await c.get("/api/v1/admin/stats", headers=auth(alice))
        check("普通用户访问管理端 → 403", r.status_code == 403, f"({r.status_code})")
        r = await c.get("/api/v1/admin/stats", headers=auth(admin))
        check("管理员统计 200", body(r)["code"] == 0)
        r = await c.post(f"/api/v1/admin/products/{pid}/remove", headers=auth(admin),
                         json={"reason": "e2e 违规测试"})
        check("管理员强制下架 200", body(r)["data"]["status"] == "removed")

        # ---------------- I. 预约发布调度器 ----------------
        print("\n--- I. 预约发布调度器 ---")
        publish_at = (datetime.now(timezone.utc) + timedelta(seconds=4)).isoformat()
        r = await c.post("/api/v1/products", headers=auth(alice),
                         json={"title": "预约发布商品", "price": 12.0, "stock": 1,
                               "category": "其他", "publish_at": publish_at})
        b = body(r)
        check("预约发布返回 scheduled", b["data"]["status"] == "scheduled",
              f'({b["data"]["status"]})')
        pid4 = b["data"]["id"]
        await asyncio.sleep(9)
        r = await c.get(f"/api/v1/products/{pid4}")
        st = body(r)["data"]["status"]
        check("调度器到点自动上架 → on_sale", st == "on_sale", f"(status={st})")

        # ---------------- J. 并发防超卖 ----------------
        print("\n--- J. 10 并发抢 1 件（Redis 分布式锁 + 乐观锁） ---")
        r = await c.post("/api/v1/products", headers=auth(alice),
                         json={"title": "并发抢购商品", "price": 999.0, "stock": 1,
                               "category": "其他"})
        pid5 = body(r)["data"]["id"]

        results = await asyncio.gather(
            *[c.post("/api/v1/orders", headers=auth(bob), json={"product_id": pid5})
              for _ in range(10)],
            return_exceptions=True,
        )
        codes = []
        for res in results:
            codes.append(("exc", None) if isinstance(res, Exception)
                         else (res.status_code, body(res).get("code")))
        success = sum(1 for sc, _ in codes if sc == 200)
        conflict = sum(1 for sc, _ in codes if sc == 409)
        print(f"         HTTP 分布: {sorted(set(sc for sc, _ in codes))}  "
              f"成功={success} 冲突={conflict}")
        check("恰好只有 1 单成功", success == 1, f"(success={success})")
        check("其余 9 单全部 409 冲突", conflict == 9, f"(conflict={conflict})")

        r = await c.get(f"/api/v1/products/{pid5}")
        pd_ = body(r)["data"]
        check("库存未变负且为 0", pd_["stock"] == 0, f'(stock={pd_["stock"]})')
        check("商品已置为「已被拍下」", pd_["status"] == "reserved", f'({pd_["status"]})')

    await _rds.aclose()

    print("\n" + "=" * 62)
    print(f"结果：{_ok} 通过 / {_fail} 失败")
    print("=" * 62)
    return _fail


sys.exit(asyncio.run(main()))
