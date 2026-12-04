"""端到端业务流程测试（覆盖简历中列出的全部技术点）。"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

from tests.conftest import auth, login, new_user, register, wait_for_message

API = "/api/v1"


# ============================ 基础 ============================
async def test_health(client):
    r = await client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["code"] == 0
    assert body["data"]["status"] == "ok"


async def test_unknown_route_returns_unified_envelope(client):
    r = await client.get(f"{API}/not-exist")
    assert r.status_code == 404
    assert set(r.json()) == {"code", "message", "data"}


# ======================== 认证授权 ========================
async def test_register_and_duplicate(client):
    username = f"u{uuid.uuid4().hex[:8]}"
    r = await register(client, username)
    assert r.status_code == 200
    assert r.json()["data"]["username"] == username

    dup = await register(client, username)
    assert dup.status_code == 409
    assert dup.json()["code"] == 40900


async def test_register_validation_error(client):
    r = await client.post(
        f"{API}/auth/register",
        json={"username": "ab", "email": "not-an-email", "password": "123"},
    )
    assert r.status_code == 422
    assert r.json()["code"] == 42200


async def test_login_wrong_password(client):
    username = f"u{uuid.uuid4().hex[:8]}"
    await register(client, username)
    r = await client.post(
        f"{API}/auth/login", json={"username": username, "password": "wrong-pwd"}
    )
    assert r.status_code == 401
    assert r.json()["code"] == 40100


async def test_requires_auth(client):
    r = await client.get(f"{API}/orders")
    assert r.status_code == 401


async def test_logout_blacklist(client):
    """登出后令牌写入 Redis 黑名单，旧令牌立即失效。"""
    _, token = await new_user(client)
    assert (await client.get(f"{API}/auth/me", headers=auth(token))).status_code == 200

    out = await client.post(f"{API}/auth/logout", headers=auth(token))
    assert out.status_code == 200

    after = await client.get(f"{API}/auth/me", headers=auth(token))
    assert after.status_code == 401
    assert after.json()["code"] == 40103  # TOKEN_REVOKED


async def test_login_rate_limit(client):
    """登录接口限流：超过阈值返回 429。"""
    username = f"probe{uuid.uuid4().hex[:8]}"
    await register(client, username)
    codes = [
        (
            await client.post(
                f"{API}/auth/login", json={"username": username, "password": "bad"}
            )
        ).status_code
        for _ in range(12)
    ]
    assert 429 in codes


# ========================== 商品 ==========================
async def test_list_products_and_filters(client):
    r = await client.get(f"{API}/products", params={"page_size": 50})
    assert r.status_code == 200
    assert r.json()["data"]["total"] >= 6

    # 分类筛选
    by_cat = await client.get(f"{API}/products", params={"category": "数码"})
    assert all(i["category"] == "数码" for i in by_cat.json()["data"]["items"])

    # JSONB 标签筛选
    by_tag = await client.get(f"{API}/products", params={"tag": "全新"})
    items = by_tag.json()["data"]["items"]
    assert items and all("全新" in i["tags"] for i in items)

    # 关键词模糊搜索
    by_kw = await client.get(f"{API}/products", params={"keyword": "iPhone"})
    assert by_kw.json()["data"]["total"] >= 1

    # 价格区间
    by_price = await client.get(
        f"{API}/products", params={"min_price": 1000, "max_price": 2000}
    )
    assert all(
        1000 <= i["price"] <= 2000 for i in by_price.json()["data"]["items"]
    )

    # 排序
    by_price_asc = await client.get(
        f"{API}/products", params={"sort": "price", "page_size": 50}
    )
    prices = [i["price"] for i in by_price_asc.json()["data"]["items"]]
    assert prices == sorted(prices)


async def test_create_and_update_product(client):
    _, token = await new_user(client)
    r = await client.post(
        f"{API}/products",
        headers=auth(token),
        json={
            "title": "测试商品-编辑",
            "description": "描述",
            "price": 123.45,
            "category": "数码",
            "tags": ["测试", "全新"],
            "stock": 2,
        },
    )
    assert r.status_code == 200, r.text
    product = r.json()["data"]
    pid = product["id"]
    assert product["status"] == "on_sale"
    assert product["price"] == 123.45

    upd = await client.patch(
        f"{API}/products/{pid}", headers=auth(token), json={"price": 99.9}
    )
    assert upd.status_code == 200
    assert upd.json()["data"]["price"] == 99.9

    # 别人的商品不能改
    _, other = await new_user(client)
    forbidden = await client.patch(
        f"{API}/products/{pid}", headers=auth(other), json={"price": 1.0}
    )
    assert forbidden.status_code == 403


async def test_scheduled_publish(client):
    """预约发布：到点后由后台调度器自动上架。"""
    _, token = await new_user(client)
    publish_at = (datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat()
    r = await client.post(
        f"{API}/products",
        headers=auth(token),
        json={
            "title": "预约发布测试",
            "price": 66.0,
            "category": "其他",
            "stock": 1,
            "publish_at": publish_at,
        },
    )
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    pid = data["id"]
    assert data["status"] == "scheduled"
    assert data["publish_at"] is not None

    # 预约中的商品对游客不可见（404），只有卖家本人能读 —— 所以这里带 token 轮询
    guest = await client.get(f"{API}/products/{pid}")
    assert guest.status_code == 404

    for _ in range(15):
        await asyncio.sleep(1)
        detail = await client.get(f"{API}/products/{pid}", headers=auth(token))
        if detail.json()["data"]["status"] == "on_sale":
            break
    # 到点自动上架后就变成公开商品，游客也能读
    assert (await client.get(f"{API}/products/{pid}")).json()["data"]["status"] == "on_sale"


async def test_off_shelf_and_relist(client):
    _, token = await new_user(client)
    pid = (
        await client.post(
            f"{API}/products",
            headers=auth(token),
            json={"title": "下架测试", "price": 10, "category": "其他", "stock": 1},
        )
    ).json()["data"]["id"]

    off = await client.post(f"{API}/products/{pid}/off-shelf", headers=auth(token))
    assert off.json()["data"]["status"] == "off_shelf"

    back = await client.post(f"{API}/products/{pid}/relist", headers=auth(token))
    assert back.json()["data"]["status"] == "on_sale"


# ========================== 订单 ==========================
async def test_full_order_flow(client):
    seller_name, seller = await new_user(client)
    buyer_name, buyer = await new_user(client)

    # 卖家发布商品
    pid = (
        await client.post(
            f"{API}/products",
            headers=auth(seller),
            json={
                "title": "订单流程测试商品",
                "price": 200,
                "category": "数码",
                "tags": ["测试"],
                "stock": 1,
            },
        )
    ).json()["data"]["id"]

    # 不能买自己的商品
    self_buy = await client.post(
        f"{API}/orders", headers=auth(seller), json={"product_id": pid}
    )
    assert self_buy.status_code == 400

    # 买家下单
    r_order = await client.post(
        f"{API}/orders", headers=auth(buyer), json={"product_id": pid, "remark": "尽快发货"}
    )
    assert r_order.status_code == 200, r_order.text
    order = r_order.json()["data"]
    oid = order["id"]
    assert order["status"] == "pending_payment"
    assert order["amount"] == 200.0
    assert order["order_no"].startswith("SO")

    # 库存扣减、商品被锁定
    product = (await client.get(f"{API}/products/{pid}")).json()["data"]
    assert product["stock"] == 0
    assert product["status"] == "reserved"

    # 状态机：未付款不能发货
    invalid = await client.post(f"{API}/orders/{oid}/ship", headers=auth(seller), json={})
    assert invalid.status_code == 409

    # 模拟支付
    paid = await client.post(f"{API}/orders/{oid}/pay", headers=auth(buyer), json={})
    assert paid.status_code == 200 and paid.json()["data"]["status"] == "paid"

    # 只有卖家能发货
    wrong = await client.post(f"{API}/orders/{oid}/ship", headers=auth(buyer), json={})
    assert wrong.status_code == 403

    shipped = await client.post(f"{API}/orders/{oid}/ship", headers=auth(seller), json={})
    assert shipped.json()["data"]["status"] == "shipped"

    done = await client.post(f"{API}/orders/{oid}/complete", headers=auth(buyer), json={})
    assert done.json()["data"]["status"] == "completed"

    # 商品变为已售出
    assert (await client.get(f"{API}/products/{pid}")).json()["data"]["status"] == "sold"

    # 状态流转日志完整
    detail = (await client.get(f"{API}/orders/{oid}", headers=auth(buyer))).json()["data"]
    assert [log["to_status"] for log in detail["logs"]] == [
        "pending_payment",
        "paid",
        "shipped",
        "completed",
    ]

    # 已售出商品无法再次下单
    _, other_buyer = await new_user(client)
    sold_out = await client.post(
        f"{API}/orders", headers=auth(other_buyer), json={"product_id": pid}
    )
    assert sold_out.status_code == 409

    # 订单列表（买卖双方视角）
    seller_orders = await client.get(
        f"{API}/orders", headers=auth(seller), params={"role": "seller"}
    )
    assert any(o["id"] == oid for o in seller_orders.json()["data"]["items"])

    # 站内信：Kafka 异步投递，轮询等待消费者写库
    titles = await wait_for_message(client, seller, "已完成")
    assert any("新订单" in t for t in titles)
    assert any("已付款" in t for t in titles)
    assert any("已完成" in t for t in titles)

    buyer_titles = await wait_for_message(client, buyer, "付款成功")
    assert any("付款成功" in t for t in buyer_titles)

    # 未读数 + 标记已读
    unread = (
        await client.get(f"{API}/messages/unread-count", headers=auth(seller))
    ).json()["data"]["unread"]
    assert unread >= 1
    marked = await client.post(f"{API}/messages/read-all", headers=auth(seller))
    assert marked.status_code == 200
    assert (
        await client.get(f"{API}/messages/unread-count", headers=auth(seller))
    ).json()["data"]["unread"] == 0


async def test_cancel_order_restores_stock(client):
    _, seller = await new_user(client)
    _, buyer = await new_user(client)
    pid = (
        await client.post(
            f"{API}/products",
            headers=auth(seller),
            json={"title": "取消订单测试", "price": 50, "category": "其他", "stock": 1},
        )
    ).json()["data"]["id"]

    oid = (
        await client.post(
            f"{API}/orders", headers=auth(buyer), json={"product_id": pid}
        )
    ).json()["data"]["id"]

    cancelled = await client.post(
        f"{API}/orders/{oid}/cancel", headers=auth(buyer), json={"remark": "不想要了"}
    )
    assert cancelled.json()["data"]["status"] == "cancelled"

    product = (await client.get(f"{API}/products/{pid}")).json()["data"]
    assert product["stock"] == 1
    assert product["status"] == "on_sale"


# ========================= 管理端 =========================
async def test_admin_stats_and_remove_product(client):
    admin = await login(client, "admin", "admin123")
    seller_name, seller = await new_user(client)

    pid = (
        await client.post(
            f"{API}/products",
            headers=auth(seller),
            json={"title": "违规商品测试", "price": 10, "category": "其他", "stock": 1},
        )
    ).json()["data"]["id"]

    # 普通用户没有管理端权限
    assert (await client.get(f"{API}/admin/stats", headers=auth(seller))).status_code == 403
    assert (await client.get(f"{API}/admin/stats", headers=auth(admin))).status_code == 200

    stats = (await client.get(f"{API}/admin/stats", headers=auth(admin))).json()["data"]
    assert stats["users"] >= 3
    assert "on_sale" in stats["products"]

    removed = await client.post(
        f"{API}/admin/products/{pid}/remove",
        headers=auth(admin),
        json={"reason": "涉嫌违禁品"},
    )
    assert removed.status_code == 200
    assert removed.json()["data"]["status"] == "removed"

    # 被下架商品不再出现在公开列表
    listing = await client.get(f"{API}/products", params={"keyword": "违规商品测试"})
    assert all(i["id"] != pid for i in listing.json()["data"]["items"])

    # 违规下架会异步通知卖家（Kafka）
    titles = await wait_for_message(client, seller, "违规")
    assert any("违规" in t for t in titles)
