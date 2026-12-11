# WallFlow 后端

UGC 图片社区（主打高清壁纸与套图）的 Go 后端，目标运行环境为 2 核 2G 单机（全栈 7 容器共存）。核心链路包含三级缓存、推拉结合关注流、RabbitMQ 互动计数聚合、重力衰减热门榜以及基于弱 `ETag` 的 `304` 短路。

[![Go Version](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Gin](https://img.shields.io/badge/Gin-1.10-008ECF)](https://github.com/gin-gonic/gin)
[![MySQL](https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3.13-FF6600?logo=rabbitmq&logoColor=white)](https://www.rabbitmq.com/)
[![Live Demo](https://img.shields.io/badge/Live%20Demo-wall.kirep.top-10B981)](https://wall.kirep.top)

- 线上地址：<https://wall.kirep.top>
- 前端仓库：[Kirep-06/wallflow-web](https://github.com/Kirep-06/wallflow-web)（Vue 3 + TypeScript + Tailwind CSS）
- 技术栈：Go 1.24、Gin、GORM (MySQL 8)、`go-redis/v9` (Redis 7)、`amqp091-go` (RabbitMQ 3.13)、L1 缓存 [`gocache`](https://github.com/Kirep-06/gocache)、JWT (HS256)、七牛云 Kodo / 本地存储双驱动、`singleflight` / `errgroup`

## 架构拓扑

```mermaid
graph TD
    Client["前端 SPA / API 客户端"] -->|"HTTP JSON / JWT / 弱 ETag 304"| API["API 进程 (cmd/api + OutboxRelay)"]
    Client -->|"客户端直传 / CDN 原图与缩略图"| Storage["七牛云 Kodo + CDN / 本地存储"]
    API -->|"直传凭证 / ?imageInfo 核验"| Storage

    API --> L1["L1 gocache (64MiB) + 大V 30s 只读快照"]
    API --> Redis[("L2 Redis 7 (会话 / 缓存 / latest / bigvs / inbox / outbox / rank:hot:top)")]
    API --> MySQL[("L3 MySQL 8 (静态主表 + 冷热分离 stats + outbox_events)")]
    API -->|"OutboxRelay Confirm: wallpaper.published"| MQ[("RabbitMQ (wallpaper.events + DLX)")]
    API -.->|"PublishLight 无 Confirm 直发: wallpaper.interaction"| MQ

    MQ -->|"feed.following.fanout (prefetch=8, 4 workers)"| Worker["Worker 进程 (cmd/worker errgroup 6 任务)"]
    MQ -->|"stats.interaction.agg (单协程, prefetch=400, 200条/2s)"| Worker
    Worker -->|"热窗口 / 大V / Stats CAS / 热榜 30d 早停扫描 & 批刷"| MySQL
    Worker -->|"推拉扇出 / Lua 原子切榜 / 批量 UNLINK"| Redis
```

## 模块设计

- **三级缓存与防击穿**：泛型 `MultiLevel[T]` 串联 L1 `gocache` (64MiB)、L2 Redis 与 L3 MySQL，回源用 `singleflight` 合并并发请求，列表页走批量 `MGet` 避免 N+1 查询。TTL 按冷热分层并带 ±10% 抖动，空值写哨兵标记防穿透，写库后按先 L2 再 L1 顺序失效。发现页最新流由永不过期的 `feed:latest`（最新 1,000 条）承接，超出窗口回源 MySQL。
- **推拉结合关注流**：发帖与 `outbox_events` 同事务落库，进程内 `OutboxRelay` 通过 `FOR UPDATE SKIP LOCKED` 和 Publisher Confirm 投递到 RabbitMQ。普通作者发帖写扩散到活跃粉丝的 `feed:inbox:{uid}`；粉丝达到 1,000 后原子晋升为大 V，改为只写个人 `feed:outbox:{author_id}`。读取关注流时，Redis Pipeline 拉取收件箱与所关注大 V 的发件箱，在 Go 侧用最大堆做 K 路归并，配合哨兵 `"0"` 防穿透和水位线冷补查。
- **高频互动写削峰**：高频计数从主表拆到 `wallpaper_stats`。下载、点赞、收藏、评论的计数增量走无 Confirm 的 `PublishLight` 通道直发 RabbitMQ（用户个人点赞与收藏明细仍同步写库）。`InteractionAggConsumer` 用单协程按满 200 条或每 2 秒合并增量，按 `wallpaper_id ASC` 批量刷盘并做防下溢保护，随后批量 `UNLINK` L2 缓存再 `Ack(true)`。停机时先 `ch.Cancel` 停止消费，再通过 `context.WithoutCancel` 刷完内存残余批次；低频 `StatsReconciler`（10s 冷静窗口 + `updated_at` CAS）负责兜底对账。
- **热门榜与 ETag 304**：Worker 每 5 分钟按 `idx_status_id` 倒序早停扫描近 30 天候选，在固定内存中按重力时间衰减算分取 Top 100，通过 Lua 脚本原子切换 `rank:hot:top` 和单调版本号 `rank:hot:version`。API 首屏返回弱 `ETag`（`W/"hot-<ver>-l<limit>-u<viewerID>"`），命中时在 Redis Lua 侧直接返回 `304 Not Modified`，不走详情装配。

## 2C2G 真机压测数据

测试环境为阿里云 ECS（2 vCPU / 2GB 内存 + 2GB Swap / 40GB 云盘，Alibaba Cloud Linux 3），MySQL 8、Redis 7、RabbitMQ 3.13、Go API、Go Worker、Nginx、Caddy 共 7 个容器同机运行。库内预置 50,000 条壁纸、图片与统计记录以及 1,000 名用户。

压测程序在 ECS 本机向 `http://127.0.0.1:8080` 施压，以避开 3Mbps 公网带宽限制。由于压测程序与 7 个服务容器共用同一颗 2 核 CPU，以下数据属于保守下界。常规组为 2s 预热加 10s 正式采样，击穿组为 100 并发同时触发。全场景 0 错误率、0 OOM、0 容器重启，压测后宿主机剩余可用内存 704 MiB（Worker 预热耗时：`feed:latest` 16.1ms，`rank:hot:top` 207.4ms）。

### 图表总览

![2C2G 真机同机对照：核心链路吞吐量提升](docs/charts/bench-2c2g-qps-comparison.png)

![2C2G 真机同机对照：P99 尾延迟优化对比](docs/charts/bench-2c2g-latency-p99.png)

![2C2G 真机 7 容器压测后常驻内存水位](docs/charts/bench-2c2g-memory-footprint.png)

### 实测明细

| 场景 | 接口与模式 | 并发 | QPS | Avg | P50 | P95 | P99 | 平均 Body | 校验 / 同机对照 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| 发现流（热窗口 + 三级缓存） | `GET /api/v1/wallpapers?limit=20` | 50 | **874.6** | 56.89ms | 52.97ms | 95.65ms | **129.30ms** | 23.4 KB | 较直查 DB 吞吐 2.11x，P99 -54.1% |
| 发现流（热窗口 + 三级缓存） | `GET /api/v1/wallpapers?limit=20` | 100 | **949.6** | 104.65ms | 99.03ms | 162.27ms | 215.59ms | 23.4 KB | `200` (0 err) |
| 发现流（关闭热窗口直查 DB） | `GET /api/v1/wallpapers?limit=20` | 50 | 414.2 | 120.13ms | 104.52ms | 223.67ms | 281.81ms | 23.4 KB | 对照基线 |
| 热门榜（200 全量 JSON） | `GET /api/v1/feed/hot?limit=20` | 50 | 701.8 | 71.10ms | 65.61ms | 123.08ms | 155.17ms | 24.1 KB | `200` (0 err) |
| 热门榜（弱 ETag 304 短路） | `GET /api/v1/feed/hot?limit=20` + `If-None-Match` | 50 | **4,118.8** | 12.13ms | 10.67ms | 21.91ms | **31.53ms** | **0 B** | 吞吐 5.87x，P99 -79.7%，省 100% 带宽 |
| 热门榜（弱 ETag 304 短路） | `GET /api/v1/feed/hot?limit=20` + `If-None-Match` | 100 | **4,364.9** | 22.88ms | 20.65ms | 42.03ms | **57.52ms** | **0 B** | `304` (0 err) |
| 热点壁纸详情（L1 `gocache`） | `GET /api/v1/wallpapers/50000` | 50 | **4,329.2** | 11.54ms | 9.58ms | 24.13ms | **35.59ms** | 1.3 KB | `200` (0 err) |
| 热点壁纸详情（L1 `gocache`） | `GET /api/v1/wallpapers/50000` | 100 | **5,048.0** | 19.77ms | 16.07ms | 39.95ms | **60.10ms** | 1.3 KB | 隔离 MySQL 读压 |
| 冷 Key 击穿（`singleflight`） | 100 并发齐发冷壁纸详情（无防护 -> 开启） | 100 | N/A | 414.8->**75.4ms** | 418.9->**75.6ms** | N/A | 513.3->**79.6ms** | 1.3 KB | MySQL 回源 100 -> 1 次 (-99.0%)，总耗时 -84.2% |
| 单图热点下载写（同步直写基线） | `POST /bench/v1/wallpapers/50000/download-sync` | 50 | 145.1 | 337.96ms | 300.45ms | 544.53ms | 1,009.01ms | 33 B | 1,451 次单行写锁竞争（对照基线） |
| 单图热点下载写（MQ 窗口聚合） | `POST /api/v1/wallpapers/50000/download`（隔离 / 生产容器） | 50 | **1,619.2 / 1,743.4** | 30.78 / 28.66ms | 29.51 / 24.16ms | 50.20 / 57.90ms | **64.70 / 88.81ms** | 33 B | 吞吐 11.16x~12.02x，P99 -93.6%，DB 写 -99.49%，零丢数 |
| 关注流（纯 SQL 拉取基线） | `GET /bench/v1/feed/following-sql`（JWT + 55 作者） | 50 | 85.3 | 560.55ms | 539.23ms | 821.15ms | 977.66ms | 9.7 KB | 对照基线（Top 20 与推拉 20/20 一致） |
| 关注流推拉结合 K 路归并 | `GET /api/v1/feed/following?limit=20`（隔离 / 生产容器） | 50 | **222.5 / 259.5** | 221.07 / 191.36ms | 201.89 / 178.49ms | 389.74 / 314.26ms | **582.63 / 390.90ms** | 13.2 / 22.3 KB | 较纯 SQL 吞吐 2.61x，P50 -62.6%，P99 -40.4%；首次冷重建 159~228ms |
| 关注流推拉结合 K 路归并 | `GET /api/v1/feed/following?limit=20`（50 普通 + 5 大 V） | 100 | **256.0** | 387.94ms | 363.61ms | 614.30ms | 799.96ms | 22.3 KB | 2 核拐点吞吐稳定 |

### 本地复现压测（`cmd/bench`）

仓库内置造数与压测工具 `cmd/bench`，默认使用独立库 `wallpaper_feed_bench`、Redis DB `1` 和 RabbitMQ vhost `/bench`，不改动开发库数据：

```bash
# 1. 启动基础设施（在全栈根目录执行，或连接本地的 MySQL 8 / Redis 7 / RabbitMQ）
docker compose up -d mysql redis rabbitmq

# 2. 创建压测专用 RabbitMQ vhost（首次执行一次）
docker exec wallflow-rabbitmq-1 rabbitmqctl add_vhost /bench
docker exec wallflow-rabbitmq-1 rabbitmqctl set_permissions -p /bench wallflow ".*" ".*" ".*"

# 3. 建库、灌入 30,000 条壁纸并运行读/写/关注流三组对照压测
go run ./cmd/bench -mode=all

# 按需单独清理、造数或重跑指定压测套件
go run ./cmd/bench -mode=clean
go run ./cmd/bench -mode=seed -wallpapers=30000
go run ./cmd/bench -mode=run -suites=read,write,feed
```

## 快速启动

### 方式一：Docker Compose 启动全栈

在上层全栈工作区根目录执行，首次启动会自动运行 `migrations/001~009*.sql` 建表：

```bash
docker compose up -d --build
# 后端健康检查：http://127.0.0.1:8080/healthz
# RabbitMQ 控制台：http://127.0.0.1:15672
```

### 方式二：本地运行 Go 服务

1. 准备配置与环境变量（密钥经环境变量注入，不写进 YAML）：
   ```bash
   cp configs/config.example.yaml configs/config.local.yaml
   cp .env.example .env
   # 在 .env 中设置至少 32 字节的 WF_AUTH_JWT_SECRET
   # 默认 storage.provider=noop、rabbitmq.enabled=false，无七牛和 MQ 也可启动
   ```
2. 初始化 MySQL 8 表结构：
   ```bash
   for f in migrations/00*.sql; do mysql -u root -p wallpaper_feed < "$f"; done
   ```
3. 启动服务与运行单元测试：
   ```bash
   # 启动 API 服务（默认 :8080，内置 OutboxRelay）
   go run ./cmd/api

   # 启动 Worker 进程（6 项周期对账/热榜快照与 MQ 消费者）
   go run ./cmd/worker

   # 编译检查与离线单元测试（基于 miniredis 与内存 stub）
   go build ./...
   go test ./...
   ```

## 目录结构

```text
backend/
├── cmd/
│   ├── api/                 # API 进程入口（配置装配、OutboxRelay 托管、有序优雅关闭）
│   ├── worker/              # Worker 进程入口（errgroup 并行托管 4 类对账/快照 + 2 类 MQ 消费者）
│   └── bench/               # 隔离环境造数与读/写/关注流对照压测工具
├── configs/
│   └── config.example.yaml  # YAML 配置模板（默认 noop 存储与关闭 MQ）
├── migrations/              # 001 ~ 009 顺序 SQL 迁移脚本
├── Dockerfile               # 多阶段静态编译镜像（同时产出 /app/api 与 /app/worker）
└── internal/
    ├── app/                 # 依赖装配（纯内存组件前置初始化 + 基础设施装配）
    ├── config/              # Viper YAML 加载、.env 注入与配置校验
    ├── infra/               # MySQL (GORM) 与 Redis 客户端初始化、探活及关闭
    ├── mq/                  # RabbitMQ 双通道客户端（Confirm + PublishLight + 拓扑声明）
    ├── cache/               # 泛型 MultiLevel[T] 三级缓存、LatestFeed、BigVSet、FollowingFeed 与 HotRank Lua
    ├── storage/             # StorageService 抽象、七牛云 Kodo 直传/?imageInfo 核验、Local 与 Noop 驱动
    ├── middleware/          # Recovery、RequestLog、CORS（放行 If-None-Match / 暴露 ETag）、JWT 鉴权、IP 限流
    ├── model/               # 领域实体与热门榜重力衰减算分函数
    ├── repository/          # MySQL / Redis 数据访问层与并发防死锁/防下溢测试
    ├── service/             # Auth / User / Upload / Wallpaper / Follow / Feed / Interaction / AdminMeta 领域服务
    ├── handler/             # Gin 路由注册（32 个 REST 接口）与 HTTP 处理器
    ├── worker/              # OutboxRelay、4 类周期对账/热榜快照任务、Fanout 与 InteractionAgg 消费者
    └── pkg/                 # cursor 游标、errno 错误码、jwtutil、response 统一信封
```
