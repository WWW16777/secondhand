# 闲置物品二手交易平台

一个面向**后端开发校招**的全栈项目：`FastAPI + PostgreSQL(异步 ORM) + Redis + Kafka`。

前端是一个极简单页（原生 HTML/JS），用于把后端能力演示出来；项目的重心在**后端架构设计**。

---

## 一、技术栈

| 层次 | 选型 |
| --- | --- |
| Web 框架 | FastAPI 0.115+（原生 async/await） |
| 数据校验 | Pydantic v2 + pydantic-settings |
| ORM | SQLAlchemy 2.0 异步 ORM（`Mapped` / `mapped_column`） |
| 数据库 | PostgreSQL 16（`asyncpg` 异步驱动） |
| 缓存 | Redis 7（`redis.asyncio`）—— 缓存、分布式锁、限流、JWT 黑名单共用 |
| 消息队列 | Kafka 3.9（`aiokafka`，KRaft 模式，无需 ZooKeeper） |
| 认证 | JWT（PyJWT）+ bcrypt 密码哈希；令牌版本号吊销 + 邮箱验证码找回密码 |
| 邮件 | SMTP（`aiosmtplib`）—— 本地用 MailHog，配置换了生产即可用 |
| 迁移 | Alembic（显式版本链，不再靠 `create_all`） |
| 部署 | Docker + Docker Compose |

数据库是 PostgreSQL，缓存是 Redis，队列是 Kafka，三个连接串缺一个就在启动时直接报错退出。

必须先把中间件起起来。所以给了 `docker compose up -d --wait` 一条命令：
三个中间件都带 `healthcheck`，`--wait` 会等它们真的就绪再返回。

想替换实现时依然很容易：`app/infra/` 为缓存和消息队列定义了抽象基类
`CacheBackend` / `MessageBroker`，业务代码只依赖接口。要换成 KeyDB、RocketMQ，
新增一个实现类改一行工厂函数即可，Service 层不动——**依赖倒置**留在架构里，
只是不再为此预先写一套用不上的实现。

---

## 二、四层架构

```
        HTTP 请求
            │
   ┌────────▼────────┐
   │   API 层        │  app/api/v1/endpoints/   路由、参数校验、鉴权、响应组装
   │  (Controller)   │  只做编排，不写业务逻辑
   └────────┬────────┘
   ┌────────▼────────┐
   │  Service 层     │  app/services/           业务规则、事务边界、缓存、事件发布
   │ (Business)      │  订单状态机、防超卖、缓存失效都在这里
   └────────┬────────┘
   ┌────────▼────────┐
   │ Repository 层   │  app/repositories/       只有数据访问，构造查询、执行 SQL
   │   (DAO)         │  可复用、可单测、不掺杂业务
   └────────┬────────┘
   ┌────────▼────────┐
   │   Model 层      │  app/models/             SQLAlchemy ORM 实体
   └─────────────────┘

   横切关注点：core/（配置、异常、统一响应、安全、日志）、infra/（缓存、锁、限流、MQ）、worker/（消费者、调度器、缓存对账）
```

**分层收益**：API 层改协议不影响业务；Service 层可被定时任务/消息消费者复用（本项目的调度器和消费者
就是直接调用 Service，走的同一套业务逻辑）；Repository 层让 SQL 集中可维护。

---

## 三、目录结构

```
Project666/
├── backend/
│   ├── app/
│   │   ├── main.py               # 应用入口：生命周期、全局异常、中间件、静态托管
│   │   ├── core/                 # 配置、异常体系、统一响应、JWT、日志
│   │   ├── db/                   # 引擎/会话、Base、跨库 JSON 与 UTC 时间类型、种子数据
│   │   ├── models/               # ORM 实体：user / product / order / message
│   │   ├── schemas/              # Pydantic 请求响应模型 + 领域事件定义
│   │   ├── repositories/         # 数据访问层（含乐观锁、JSONB 查询）
│   │   ├── services/             # 业务层：auth / product / order / message / admin
│   │   ├── infra/                # 缓存、分布式锁、限流、消息队列（抽象接口 + Redis/Kafka 实现）
│   │   ├── api/                  # 依赖注入 + v1 路由
│   │   └── worker/               # 事件消费者、预约发布调度器、缓存对账任务
│   ├── migrations/               # Alembic 迁移（0001 baseline / 0002 账号安全+图片）
│   ├── alembic.ini
│   ├── tests/                    # pytest：端到端 + 并发防超卖 + 安全边界（连真实中间件）
│   ├── scripts/
│   │   ├── create_db.py          # 目标库不存在时自动创建（幂等）
│   │   ├── reset_demo.py         # 一键恢复干净演示数据（重建库 + 清 Redis/Kafka）
│   │   ├── create_admin.py       # 管理员引导（create / promote）
│   │   ├── verify_infra.py       # Redis / Kafka 适配层逐项验收
│   │   ├── verify_e2e.py         # 完整业务验收（含 Redis 侧副作用核对）
│   │   └── verify_ratelimit.py   # 限流由真实 Redis 滑动窗口驱动
│   ├── uploads/                  # 商品图片（本地存储，生产换对象存储）
│   ├── requirements.txt
│   ├── pytest.ini
│   ├── .env.example              # 后端配置模板
│   └── Dockerfile
├── docs/                         # 四份配套文档（给面试和复盘用）
│   ├── 从零构建指南.md            # 从空目录开始的 12 阶段施工指南（照着敲就能搭出来）
│   ├── 项目设计构思指南.md        # 从业务动作推导表/接口/Service/Redis/锁/Kafka 的设计方法论
│   ├── 面试问答手册.md            # 56 道高频题 + 口播级参考答案 + 反问清单 + 数字速查
│   └── 项目拷打.md                # 40 道压力追问逐题应答 + 核对出的 9 个实现缺口
├── frontend/index.html           # 极简单页（由后端直接托管）
├── docker-compose.yml            # PostgreSQL + Redis + Kafka（api 在 full profile 下）
├── .env.example                  # docker compose 变量模板
└── run-docker.bat / .sh          # ★ 一键：起容器中间件 + 本机跑后端
```

---

## 四、简历四条技术点的落地实现

### 1. 架构分层：四层架构 + Pydantic 校验，统一异常/响应，解耦前后端，Docker Compose 一键部署

- **统一响应**：所有接口返回 `{code, message, data}` 信封。`success` 时 `code=0`，
  由 `app/core/response.py` 的 `ApiResponse[T]` 泛型模型约束，Swagger 文档里能直接看到结构。
- **统一异常**：`app/core/exceptions.py` 定义 `BizError` 基类（携带业务码 + HTTP 状态码），
  派生 `AuthError / ForbiddenError / NotFoundError / ConflictError / RateLimitError / BusinessError`。
  在 `main.py` 注册全局处理器，把业务异常、参数校验异常、HTTP 异常、未捕获异常**统一转成同一格式**。
  业务代码只 `raise`，不用关心响应怎么拼。
- **Pydantic 校验**：请求体用 `ProductCreate` 等模型约束（价格 > 0、标签去重截断、用户名正则），
  校验失败由全局处理器转成 `422 + 字段级错误明细`。
- **Docker Compose**：`docker compose up -d --wait` 一键在本机拉起 PostgreSQL + Redis + Kafka，
  后端在本机直接跑（改代码 `--reload` 即时生效、方便断点调试）；三个中间件都带 `healthcheck`，
  `--wait` 会等它们真的就绪再返回。需要"整栈容器化"时加一个 profile 即可：
  `docker compose --profile full up -d --build`，此时 API 容器通过
  `depends_on: service_healthy` 保证在三个中间件就绪后才启动。

### 2. 认证授权：JWT 认证授权，Redis 黑名单失效，支持违规商品下架

- **JWT**：`security.py` 用 HS256 签发，载荷含 `sub`（用户 id）、`jti`（唯一 id）、`exp`、`ver`（令牌版本）。
- **Redis 黑名单失效**：这是 JWT 无状态特性的补丁。登出时把该令牌的 `jti` 写入
  `jwt:blacklist:{jti}`，**TTL 设为令牌剩余有效期**（过期即自动清理，不占内存）。
  之后每次请求校验都在缓存里查一次 `jti`，命中则拒绝。
  → 解决了"JWT 签发后无法主动失效"的经典问题。
- **令牌版本号（吊销全部令牌）**：`users.token_version` 与 JWT 的 `ver` 比对。
  改密码 / 重置密码 / 「登出所有设备」时 +1，**所有已签发的令牌立刻失效**。
  黑名单只能吊销单个 jti（服务端并不知道用户签发过多少令牌），版本号用一个整数
  表达"这一代全废"。这是"改密码后旧 token 还能用"缺口的正解。
- **找回密码**：`POST /auth/password/forgot` 发 6 位邮箱验证码，
  `POST /auth/password/reset` 校验后重置。三个细节：
  1. **只给已验证邮箱发码**（`email_verified_at` 非空）——否则"注册时填别人的邮箱"
     就能重置他人密码，属于定向接管；
  2. **响应与邮箱是否存在完全一致**，不返回"该邮箱未注册"，避免账号枚举；
  3. 验证码存 Redis（300s TTL）、**校验通过即删除**（一次性）、错误 5 次即作废，
     同邮箱 60 秒冷却 + 每小时 5 次上限。
- **账号锁定**：同一账号连续失败 5 次锁 15 分钟（`login:fail:{user_id}`）。
  IP 限流挡不住"换 IP 撞同一个账号"，这一层按账号挡。
- **权限控制**：`require_admin` 依赖做角色校验；商品操作校验归属权（只能改自己的商品）。
- **违规商品下架**：`POST /admin/products/{id}/remove` 把商品置为 `removed`，
  并从公开列表消失，同时发事件通知卖家。

### 3. 数据优化：PostgreSQL 异步 ORM、JSONB 标签、联合索引；Redis 缓存、限流、分布式锁防超卖，保证原子性

- **异步 ORM**：全链路 async（`asyncpg` + `AsyncSession`），连接池 `pool_size/max_overflow/pool_pre_ping`。
- **JSONB 标签**：`tags` 字段直接用 PG 原生的 `JSONB` 类型（`sqlalchemy.dialects.postgresql.JSONB`）；
  标签筛选用 JSONB 的 `?` 存在操作符（等价于 `tags @> '["标签"]'`），
  配合 GIN 索引（`ix_product_tags_gin`）避免全表扫描。注意索引必须是默认的 `jsonb_ops`：
  `jsonb_path_ops` 只支持 `@>` / `@?` / `@@`，**不认 `?`**。
- **联合索引**：`(status, category)`、`(seller_id, status)`、`(status, created_at)`，
  覆盖"按状态+分类筛选"和"查我的商品"两个高频查询；`message` 表有 `(user_id, is_read)` 覆盖未读查询。
- **Redis 缓存**：商品详情与列表结果缓存（列表 key 按查询条件做 MD5）。
  一致性走**两层**：① 写操作后**精确失效**——只删被改商品的详情键，
  列表键无法从"改了哪个商品"反推，整体失效 `product:list:*`；
  ② 后台**缓存对账**任务（`worker/cache_reconciler.py`）按 `updated_at` 增量扫描，
  纠正第一层漏掉的脏键——平时是零副作用的心跳，删到非 0 才告警。
  第一层删缓存失败时**不阻塞写操作**（只记 WARNING），残留脏键由第二层在下一轮清掉。
- **缓存三件套**：**穿透**用空值哨兵（`__NULL__` + 短 TTL，不能存 JSON `null`，否则和未命中分不开）；
  **击穿**用 `SET NX` 锁 + **锁内双检**（只让一个请求回源，抢不到锁的降级直查而非报错）；
  **雪崩**用 TTL 随机抖动（`基础值 + random(0, 8)`，列表缓存尤其需要——它被整批删、整批回填）。
- **限流（滑动窗口 + 双维度）**：
  - 计数用 **ZSET + Lua** 原子完成（不是 `INCR` + `EXPIRE` 两次往返，也不是固定窗口）。
    固定窗口在边界处能打出双倍流量（59.9s 打满一次、60.1s 再打满一次）。
  - 全局中间件按 IP 兜底（`fail-open`，Redis 故障不拖垮全站）；
    端点级策略按 IP / 用户 / IP+用户名三种维度（`POLICIES` 集中配置）。
  - 认证与发信类接口 **fail-closed**：Redis 挂掉时宁可拒绝服务，
    也不能让登录爆破变成无上限。
  - 下单、发商品、上传图片、注册、找回密码都有独立策略，
    不再只有登录一个口子有细粒度限制。
  - `X-Forwarded-For` 默认**不信任**，只有配了反向代理才打开 —— 无条件信任等于让客户端自己填 IP。
- **图片上传**：`POST /products/images` 先传图拿 URL，再发布商品。
  服务端校验顺序是「限大小（读 max+1 字节，不整个读进内存）→ 验魔数（不听 Content-Type）
  → 服务端生成文件名」，刻意不收 SVG（XML 可内嵌脚本，同源托管就是存储型 XSS）。
- **重复下单防护**：`orders` 上有**部分唯一索引**
  `(buyer_id, product_id) WHERE status <> 'cancelled'`。应用层的状态检查挡不住
  "并发 + 前端重试"，数据库约束才是最后一道；用部分索引是因为取消后应该能重新下单。
- **分布式锁防超卖**（重点）：
  ```
  ① SET lock:product:{id} {token} NX EX 10     分布式锁，串行化同一商品的并发下单
  ② UPDATE products SET stock=stock-1, version=version+1
     WHERE id=? AND version=? AND stock>=1     乐观锁，数据库层兜底
  ③ 释放锁用 Lua 脚本比对 token 后删除           防止误删他人持有的锁
  ```
  两道防线：锁解决并发进入，乐观锁保证即使锁失效也不会把库存扣成负数。
  `tests/test_concurrency.py` 用 10 个买家并发抢 1 件商品，断言**只有 1 单成功、库存不为负**。

### 4. 业务消息：商品发布预约、订单状态机、模拟支付；Kafka 异步通知，消费者写站内信，提升响应与容错

- **预约发布**：发布商品时可指定 `publish_at`，商品先进入 `scheduled`；
  后台调度器（`worker/scheduler.py`）轮询到点自动上架并发事件通知卖家。
- **订单状态机**：`ORDER_STATE_MACHINE` 显式定义合法流转
  （`待付款 → 已付款 → 已发货 → 已完成`，另可 `取消`）。
  非法流转（如未付款就发货）直接 `409`，每次流转都写 `order_status_logs` 审计日志。
- **模拟支付**：`POST /orders/{id}/pay` 完成状态流转并记录 `paid_at`。
- **Kafka 异步通知**：下单/支付/发货/完成等动作**只发布事件**，不阻塞主请求；
  消费者（`worker/consumer.py`）订阅 `secondhand.order.events` /
  `secondhand.product.events` 两个 topic，异步写站内信。
  → 这就是"提升响应速度与容错能力"：通知渠道出问题也不影响下单主流程。
- **消费者幂等**：以 `event_id` 做去重（缓存 `SET NX`），避免 Kafka 重投递导致重复通知。
  幂等键在**站内信落库之后**才写，所以语义是 at-least-once 而不是 at-most-once。
- **毒消息不会卡死分区**：处理失败会 `seek` 回原位重试，但重试**有上限**
  （`KAFKA_MAX_HANDLE_ATTEMPTS`，默认 5 次）。无限重试看起来更"安全"，实际是一条
  永远处理不了的消息就能把整个分区堵死，后面所有正常消息都消费不到。
- **topic 带环境前缀**：`KAFKA_TOPIC_PREFIX` 在测试里自动设为 `test-`。
  测试和开发共用一个 Kafka 集群时，测试事件里的 `user_id` 在开发库里不存在，
  混在一起消费必然产生脏数据 —— 靠独立消费组是隔不开的，必须换 topic。
- **启动时确认中间件可用**（不静默降级）：
  1. `settings.validate_required()` —— 三个连接串缺任何一个直接抛错，拒绝启动；
  2. `wait_cache_ready()` —— 探活 Redis，不通就报错退出（缓存和分布式锁是下单链路的硬依赖）；
  3. `start_broker_with_retry()` —— Kafka 容器 `healthcheck` 通过 ≠ 客户端立刻可用，
     topic leader 与 group coordinator 的元数据还在传播，此时 `start()` 会抛
     `NotLeaderForPartition` / `GroupCoordinatorNotAvailable`。所以带**退避重试 5 次**
     （1/2/4/8/8 秒），仍失败就抛异常让启动失败。

  这里刻意不做降级：宁可服务起不来（部署时立刻发现），也不要"服务在跑、事件却永远发不出去"
  （要等用户反馈收不到站内信才暴露）。

---

## 五、快速开始

### 方式 A（推荐）：中间件跑本机 Docker，后端在本机跑

一条命令搞定：拉起容器 → 等健康检查通过 → 建库 → 在本机启动后端（改代码 `--reload` 即时生效）。

```bash
# Windows
run-docker.bat

# macOS / Linux
chmod +x run-docker.sh && ./run-docker.sh
```

**中间件没起来时会直接中断并给出排查命令**，不会带着连不上的 Redis / Kafka 硬跑。

端口默认值（都在根目录 `.env` 里可改，模板 `.env.example`）：

| 中间件 | 宿主机端口 | 变量 |
| --- | --- | --- |
| PostgreSQL | `5433` | `PG_HOST_PORT` |
| Redis | `6379` | `REDIS_HOST_PORT` |
| **Kafka** | **`29092`** | `KAFKA_HOST_PORT` |

> **为什么 PG 用 5433 而不是 5432**：本机很可能已经装了原生 PostgreSQL 并占着 5432，
> 用 5433 直接避开，不用停本机服务，也不用改本机 PG 的任何配置。
> 改了 `PG_HOST_PORT` 的话，`backend/.env` 里 `DATABASE_URL` 的端口要跟着改。

Kafka 特意用了 `29092` 这个外部监听器，和容器内部的 `9092` 区分开 —— 否则宿主机客户端会
拿到 `kafka:9092` 这个解析不了的地址。`docker-compose.yml` 里 `KAFKA_ADVERTISED_LISTENERS`
用的是同一个变量，改端口不会改漏。

想手动来也行：

```bash
docker compose up -d --wait     # 起 PG / Redis / Kafka / MailHog，--wait 等 healthcheck 通过

cd backend
pip install -r requirements.txt
cp .env.example .env            # 里面有三个连接串（+ SMTP 指向本机 MailHog），按需改端口/密码
python scripts/create_db.py     # 目标库不存在就建一个（幂等）
alembic upgrade head            # 建表 / 升级到最新结构
uvicorn app.main:app --reload --port 8000
```

> **已有开发库**（表是 `create_all` 时代建的）第一次接 Alembic 时先打一次标记，
> 否则 `upgrade` 会试图重复建表：
>
> ```bash
> alembic stamp 0001_baseline
> alembic upgrade head
> ```
>
> 邮件不发真实地址：MailHog 的 Web 界面在 <http://localhost:8025>，
> 找回密码的验证码在那里看。

停容器用 `docker compose down`（数据保留），`docker compose down -v` 连数据一起清掉。

### 方式 B：整栈容器化（交付 / 演示）

```bash
docker compose --profile full up -d --build
docker compose logs -f api
```

API 容器通过服务名 `postgres` / `redis` / `kafka:9092` 与中间件互联（走容器网络，
不受宿主机端口映射影响）。注意：和方式 A 同时跑会抢 8000 端口。

两种方式起来之后：http://127.0.0.1:8000 是前端页面，http://127.0.0.1:8000/docs 是 Swagger 文档。

### 演示账号（首次启动自动初始化）

| 账号 | 密码 | 角色 |
| --- | --- | --- |
| `admin` | `admin123` | 管理员 |
| `alice` | `123456` | 卖家（已发布 6 件商品） |
| `bob` | `123456` | 买家 |

**建议演示动线**：用 `bob` 登录 → 商品广场下单 → 模拟支付 → 切 `alice` 发货 → 切回 `bob` 确认收货
→ 查看双方站内信 → 用 `admin` 登录，在管理后台强制下架一件商品并查看卖家收到的通知。

---

## 六、接口一览（共 34 个接口）

| 模块 | 方法与路径 | 说明 |
| --- | --- | --- |
| 认证 | `POST /api/v1/auth/register` | 注册（每 IP 5 次/小时） |
| | `POST /api/v1/auth/login` | 登录（IP+用户名 10 次/分，账号级失败锁定） |
| | `POST /api/v1/auth/logout` | 登出（令牌进黑名单） |
| | `POST /api/v1/auth/logout-all` | 登出所有设备（令牌版本 +1） |
| | `GET /api/v1/auth/me` | 当前用户 |
| | `POST /api/v1/auth/password/forgot` | 申请找回密码（发邮箱验证码） |
| | `POST /api/v1/auth/password/reset` | 验证码重置密码（吊销全部旧令牌） |
| | `POST /api/v1/auth/email/send-code` | 发送邮箱验证码 |
| | `POST /api/v1/auth/email/verify` | 提交邮箱验证 |
| 用户 | `PATCH /api/v1/users/me` | 改资料（换邮箱会重置验证状态） |
| | `POST /api/v1/users/me/password` | 改密码（吊销全部旧令牌） |
| 商品 | `GET /api/v1/products` | 列表（关键词/分类/JSONB 标签/价格区间/排序，带缓存） |
| | `POST /api/v1/products` | 发布（支持预约发布、最多 5 张图） |
| | `POST /api/v1/products/images` | 上传商品图片（JPG/PNG/WEBP/GIF，≤2MB） |
| | `GET /api/v1/products/{id}` | 详情（带缓存，浏览量自增） |
| | `PATCH /api/v1/products/{id}` | 编辑 |
| | `POST /api/v1/products/{id}/off-shelf`、`/relist` | 下架 / 重新上架 |
| | `GET /api/v1/products/mine` | 我的商品 |
| | `GET /api/v1/products/meta/categories` | 分类统计 |
| 订单 | `POST /api/v1/orders` | 下单（分布式锁 + 乐观锁防超卖 + 防重复下单） |
| | `GET /api/v1/orders` | 列表（买家/卖家视角） |
| | `GET /api/v1/orders/{id}` | 详情（含状态流转日志） |
| | `POST /api/v1/orders/{id}/pay`、`/ship`、`/complete`、`/cancel` | 状态机流转 |
| 站内信 | `GET /api/v1/messages`、`/unread-count` | 列表 / 未读数 |
| | `POST /api/v1/messages/{id}/read`、`/read-all` | 标记已读 |
| 管理端 | `GET /api/v1/admin/stats`、`/users`、`/products` | 统计 / 用户 / 全量商品 |
| | `POST /api/v1/admin/products/{id}/remove` | 违规商品下架 |
| | `POST /api/v1/admin/users/{id}/active` | 启用 / 禁用用户 |
| 系统 | `GET /health` | 健康检查（含依赖状态） |

---

## 七、测试与验收

**全部跑在真实中间件上** —— 没有替身实现，所以测试通过就意味着三件中间件真的接通了。

### 1. pytest（业务流程 + 并发防超卖）

```bash
docker compose up -d --wait     # 先起中间件（含 MailHog）
cd backend
pytest -q                       # → 31 passed
```

不需要额外配置：测试会自动**重建独立的测试库 `secondhand_test`**、把 Redis 切到 **db 1**、
把 Kafka topic 加上 `test-` 前缀并用独立消费组 `secondhand-test`，
所以**不会污染开发环境的数据**，也不会抢走正在运行的开发服务的分区。

- `tests/test_flow.py`：注册/登录/登出黑名单/限流/参数校验、商品增删改查与 JSONB 标签筛选、
  预约发布自动上架、完整订单状态机、取消回补库存、Kafka 异步送达站内信、管理员权限与违规下架。
- `tests/test_concurrency.py`：10 个买家并发抢 1 件商品，断言只有 1 单成功且库存不为负。
- `tests/test_cache.py`：缓存一致性两层策略的逐条验证 —— 精确失效只删受影响详情键、
  对账在缓存一致时零副作用 / 漏删时能纠偏、浏览量自增不影响 `updated_at`。
- `tests/test_security.py`：**安全边界回归** —— 非公开商品的三种视角（游客 403/404、本人 200）、
  并发注册必须 409、找回密码全流程（测试里起了一个**真实 SMTP 收信端**，验证码从邮件正文里取，
  不是从日志里读）、重置/改密码后旧令牌失效、
  账号锁定、重复下单、图片上传的类型与大小校验、下单限流确实按用户维度计数。

> 站内信断言用的是**轮询等待**而不是固定 `sleep`：真实 Kafka 的投递 + 消费组 rebalance
> 都是秒级的，写死等待时间在慢机器上必然偶发失败。

### 2. 验收脚本（打的是正在运行的服务，核对 Redis 侧副作用）

pytest 关心"业务逻辑对不对"，三支脚本进一步看"中间件里到底发生了什么"：

```bash
cd backend
python scripts/verify_infra.py        # 缓存 / 消息队列适配层逐项验收
python scripts/verify_e2e.py          # 完整业务验收（含 Redis 侧证据）
python scripts/verify_ratelimit.py    # 限流是否真由 Redis 计数驱动
```

| 脚本 | 断言 | 验证点 |
| --- | --- | --- |
| `verify_infra.py` | 15 | Redis 的 `SET NX` / `TTL` / `INCR` / Lua 比对删除 / `SCAN` 批量删；Kafka 生产 → topic → 消费闭环 |
| `verify_e2e.py` | 50 | `product:list:*` 缓存键与 TTL；**精确失效**（被改商品的详情键删除、未受影响商品的详情键保留、列表键整体失效）；`jwt:blacklist:*` 登出黑名单；`lock:product:*` 锁的获取与释放；`event:handled:*` 消费幂等键；Kafka 消费者异步写站内信；401/403；非法状态流转 409；预约发布调度器；10 并发抢 1 件 |
| `verify_ratelimit.py` | 14 | `rl:global:*` 每请求原子自增到 84、第 61 次起 429、计数键自动过期、窗口滚动后计数重置、登录单独限流 10 次 |

三个脚本的注意事项（都已处理，属于可复用经验）：

- `verify_e2e.py` 会定期清 `rl:*`，所以**默认限流配置（60 次/分）下也能跑通**，不必临时放宽。
- 清理只按本项目自己的键前缀定点删除（`rl:` / `product:` / `lock:` / `event:handled:` /
  `jwt:blacklist:`），**不用 `flushdb`**，不会误伤同一 Redis 实例上的其它项目。
- `verify_infra.py` 用**一次性消费组**发探针事件。若直接用默认 broker，
  它会和后端服务同属 `secondhand-platform` 组，同一 topic 的分区被瓜分，
  探针自己的消息可能被后端消费掉，产生「收不到」的假故障。

### 3. 重置演示数据（面试演示前）

验收脚本会往库里灌商品和订单，跑完想回到刚部署的干净状态时：

```bash
cd backend
python scripts/reset_demo.py     # 重建业务库 + 按前缀清 Redis 键 + 删除 Kafka topic 与消费组
# 然后重启后端，启动时自动建表并写入演示数据（admin / alice / bob + 6 件在售商品）
```

> 顺序是先停服务、再重置。库里没有活跃连接时 `DROP DATABASE` 最干净；
> 服务还在跑的话，它的连接池会立刻重连到刚被删掉的库上刷错误日志。

---

## 八、面试可能会追问的点（提前想好）

1. **为什么 JWT 还要配 Redis 黑名单？** JWT 无状态、无法主动失效；黑名单是"以状态换安全"，
   TTL 跟随令牌剩余寿命，成本可控。另一种方案是双令牌（access + refresh）或版本号。
2. **分布式锁为什么还要乐观锁？** 锁会有失效场景（网络分区、GC 停顿、锁超时），
   乐观锁 `WHERE version=? AND stock>=1` 是最后一道不可绕过的数据库层保障。
3. **锁释放为什么用 Lua？** `GET` + `DEL` 非原子，可能删掉别人刚拿到的锁；
   用 Lua 把"比对 token 再删除"做成原子操作。
4. **缓存一致性怎么保证？** 两层：① 写操作后**精确失效**（只删被改商品的详情键，
   列表键整体失效）；② 后台**对账任务**按 `updated_at` 增量扫描纠偏——平时零副作用，
   删到非 0 才告警。第一层删缓存失败不阻塞写操作，交给第二层兜底。
   为什么不用延迟双删：它的延迟 T 没有理论值（取决于 DB 负载 / 网络 / GC 停顿，无上界），
   且只把窗口从"永久"缩到"一个 T"，并不保证一致；对账的覆盖是持续的，不是赌一次 T。
   要求更强一致时还可以订阅 binlog（Canal）。
5. **消费端如何保证幂等？** 用事件 `event_id` + 缓存 `SET NX` 去重；
   生产上还可结合业务唯一键或落库唯一索引。
6. **为什么 JSONB 而不是关联标签表？** 标签是弱结构、读多写少、需按标签筛选；
   JSONB + GIN 索引能兼顾灵活性与查询效率，省掉一张多对多表和关联查询。
7. **为什么不做本地降级（内存缓存 / 进程内队列 / SQLite）？** 降级实现会掩盖真实问题：
   本地全绿、换台机器接上真中间件就炸；而且"两套实现 + 开关切换"会让代码里到处是分支。
   所以只保留真实实现，连接串缺一个就在启动时报错退出。抽象接口 `CacheBackend` /
   `MessageBroker` 仍然保留 —— 想替换实现时新增一个类、改一行工厂函数即可，Service 层不动。
   （真要做降级，也应该是在 `infra/` 加一个实现、在启动时显式选择，而不是让业务代码感知。）
8. **Kafka 挂了会不会影响下单？** 下单主流程只在事务提交后 `publish`，不等消费结果；
   消费者是独立协程订阅 topic，写站内信失败也不回滚订单。启动阶段对 Kafka 退避重试 5 次，
   仍失败就拒绝启动 —— 避免"服务在跑但事件永远发不出去"。`publish_event` 本身也带 3 次重试。
   更严谨的方案是**本地消息表（事务性发件箱）**：事件与业务数据同事务落库，再由后台任务投递，
   彻底消除"订单已提交但事件丢了"的窗口 —— 本项目没做，见第九节取舍。

---

## 九、已知取舍（诚实说明）

- 迁移已接入 Alembic（`0001` baseline + `0002` 账号安全与图片）。**服务启动时自己跑
  `alembic upgrade head`**，所以空库、旧库、测试库走的是同一条路径，不存在"代码升级了但库里少一列"。
- 缓存一致性是**最终一致**而非强一致：列表键只能整体失效（查询条件无法反查），
  对账补偿的间隔是 60s，最坏情况下脏数据能存活这么久。要更强一致得订阅 binlog 做实时失效，
  或者干脆不缓存这类数据。
- 预约发布调度器与缓存对账都在 API 进程内，调度器已加 Redis 锁（多副本只有一个实例执行），
  但"后台任务和 API 实例绑在一起"本身不该是最终形态，生产应拆成独立 worker 或 K8s CronJob。
- 限流是**滑动窗口**（ZSET + Lua），不是固定窗口 —— 后者在窗口边界能打出双倍流量。
  代价是每个请求在 Redis 里留一个成员，内存开销比计数器大；量级再大要换成令牌桶。
- 事件发布在业务事务提交之后，失败只记 ERROR、不再把成功的写操作变成 500。
  但"业务成功、通知丢失"的窗口仍在，彻底解决要本地消息表（事务性发件箱）+ 后台投递。
- 中间件不可用时服务直接启动失败（fail-fast），不做降级。这是刻意的：本地开发有
  `docker compose up -d --wait` 兜底，生产也应该让故障立刻暴露而不是静默降级。
- 商品图片存本地 `backend/uploads`，只适合单机演示；多副本/生产要换对象存储（OSS/S3），
  接口形态不变（改 `services/storage.py` 一处）。
- 测试直接连真实中间件（含 MailHog），因此跑测试前必须先起好 Docker 中间件；换来的是
  "测试通过 = 中间件真的接通了"，代价是比纯内存测试慢。
