# 架构与数据流

## 1. 总体架构

“115 本地文件同步器”采用控制台与存储连接器分离的双容器架构：

| 组件 | 技术栈 | 职责 |
| --- | --- | --- |
| `sync115` | Python 3.12、FastAPI、SQLite、httpx | Web 界面、配置、比对任务、同步队列、调度、授权、风控、通知、AI 助手 |
| `sync115-storage` | Go 1.23 标准库 | 115 Open API 连接器、本地目录浏览/扫描、inotify 增量监听、云端快照、秒传/上传、云端删除 |

两个容器位于同一内部 Docker 网络，控制台通过 `http://sync115-storage:8080` 调用 storage，请求头携带 `X-Internal-Token`。storage 不映射宿主机端口。

```mermaid
flowchart TB
    subgraph Browser[浏览器]
        UI[单文件中文 Web UI]
    end
    subgraph App[sync115 控制台容器]
        API[FastAPI 路由]
        Sync[SyncService 调度]
        DB[(SQLite /data/sync115.db)]
        Budget[访问预算与健康检查]
        AI[AI 助手]
    end
    subgraph Storage[sync115-storage 容器]
        HTTP[internal HTTP API]
        Scan[本地扫描与 inotify]
        Connector[115 连接器]
    end
    UI --> API
    API --> Sync
    Sync --> DB
    API --> DB
    Sync -->|X-Internal-Token| HTTP
    Budget -->|X-Internal-Token| HTTP
    HTTP --> Scan
    HTTP --> Connector
    Scan --> Local[(/source 只读挂载)]
    Connector --> Cloud[(115 云端目标目录)]
    API -.-> AI
```

## 2. 目录比对与同步上传拆分

v0.4.0 起，目录比对与同步上传是两个独立阶段：

### 2.1 目录比对（只更新队列，不上传）

```mermaid
flowchart LR
    Trigger[手动“立即比对”或自动比对计划] --> Scan[storage 扫描本地文件]
    Scan --> Diff[与本地 files 表比对]
    Diff --> Snapshot[读取 115 云端目录快照]
    Snapshot --> Plan[生成差异计划]
    Plan --> Item[(compare_items 比对结果)]
    Plan --> Directory[(compare_directories 目录差异)]
    Plan --> Jobs[(jobs 同步任务队列)]
    Plan --> Task[(compare_tasks 比对任务)]
```

- 全量比对：重新扫描本地并替换 `files`，再读取云端快照生成队列。storage 全量扫描会同时返回本地目录列表，用于目录级差异比对。
- 增量比对：storage 通过 inotify 监听变化，App 应用新增/修改/删除；仅本地删除且不需要云端快照时直接处理并返回。
- 比对结果会写入 `compare_items`，供 Web“比对结果列表”展示；同时生成/更新 `jobs` 中的待上传、冲突等任务。
- 目录级差异写入 `compare_directories`：`local_only` 表示本地目录在云端不存在，`cloud_only` 表示云端目录在本地不存在；目录页签支持按状态筛选与关键字搜索。
- 比对结果按云端相对路径分类：本地新增且云端缺失 → 待上传；本地与云端同路径 → 已存在，若大小/哈希不同则按覆盖策略标记冲突或待覆盖；仅云端存在 → 记为“云端多出”，默认不自动处理，开启删除策略时才会删除云端副本。
- 跨目录重复识别：对本地目标路径在云端缺失的文件，先在同字节大小的云端候选中按“文件名完全相同”与“规范化文件名/扩展名相同”规则识别；剩余候选在启用大模型且 `ai.compare_match=true` 时分批调用 AI 判断，AI 失败或无法确认时回退为待上传。被识别的云端文件计入保护集合，不进入云端多出与删除列表。
- AI 匹配通过 `app/ai_assistant.py` 的 `match_duplicates()` 复用 OpenAI 兼容 `/chat/completions` 接口，要求模型只返回 JSON 映射并严格校验编号范围；文件路径仅作为匹配数据发送。
- 重复比对时会保留已有的待上传任务并准确计入汇总，不会出现“列表有待上传项但汇总为 0”的情况。
- 比对阶段不会调用上传接口。

### 2.2 同步上传（只消费队列，不比对）

```mermaid
flowchart LR
    Start[手动“开始同步”或自动同步计划] --> Precheck[检查账号/网络/冷却]
    Precheck --> Jobs[读取 pending 任务]
    Jobs --> Upload[逐个上传：秒传或普通上传]
    Upload --> Wait[按上传间隔 ± 随机浮动等待]
    Wait --> Next{还有待上传且未达上限?}
    Next -->|是| Upload
    Next -->|否| Done[记录 run 并通知]
```

- 同步只读取现有 `jobs` 队列，不会自动重新扫描本地或读取云端快照。
- 队列为空时手动开始同步会提示先执行目录比对。
- 每个文件上传完成后，下一次上传前等待 `上传间隔 × (1 ± 随机浮动%)`；该等待跨调度周期生效，不会因周期重启而绕过。
- 自动同步仅在同步时间窗内开始新的上传；手动开始不受时间窗限制，但仍遵守间隔、冷却、单轮/每日上限与请求预算。
- 默认关闭云端删除；开启后比对阶段会删除云端多出的文件。

### 2.3 互斥与排队

- 同步任务运行中触发比对：比对进入排队状态（`compare_queued=true`），等待当前同步结束后自动开始。
- 比对任务运行中触发同步：同步等待当前比对结束后开始消费最新队列。
- 编辑或清理队列类接口在比对/同步进行中会返回 409，避免并发修改冲突。
- 调度器为单进程 asyncio 任务：`_loop` 负责同步，`_compare_loop` 负责比对。

## 3. 调度模型

### 3.1 比对计划

配置位于 `schedule` 的比对字段：

- `compare_enabled`：自动比对开关；关闭时仅响应手动“立即比对”。
- `scan_poll_seconds`：自动比对开启后，增量检查的轮询间隔（默认 30 秒，5–3600）。
- `full_scan_hours`：全量扫描与云端校准间隔（默认 24 小时，0 表示仅启动/手动全量）。
- `compare_window_enabled/start/end`：比对时间窗，支持跨午夜；手动比对不受时间窗限制。

### 3.2 同步计划

配置位于 `schedule` 的同步字段：

- `enabled`：自动同步开关。
- `interval_minutes` / `jitter_percent`：逐个上传的基础间隔与随机浮动。
- `window_enabled/start/end`：同步时间窗，支持跨午夜。

### 3.3 限制与风控

- `limits.max_uploads_per_run` / `max_uploads_per_day`：单轮/每日上传上限（0 为不限制）。
- `limits.min_interval_seconds`：上传最小间隔下限。
- `health`：账号/网络检查、冷却时间、每小时/每天请求预算与提醒线。
- 请求预算由 `access_budget.py` 统计，内部请求日志会记录 `storage /v1/...` 调用耗时；`/v1/account` 实际对应 115 用户信息接口，`/v1/local-browse` 为本地目录列表。
- 发生 401/授权失效、限流或网络异常时，同步会进入相应冷却/失败处理，不会绕过预算继续上传。

## 4. 数据库表（SQLite）

数据库文件位于容器内 `/data/sync115.db`（由部署目录 `data/` 挂载）。

| 表 | 用途 |
| --- | --- |
| `config` | 当前配置 JSON |
| `meta` | 迁移标记、全量扫描时间等元数据 |
| `files` | 本地扫描到的文件（相对路径、大小、mtime、sha1） |
| `jobs` | 同步任务队列（pending/uploading/done/failed/conflict），按 `rel_path + target_cid` 唯一 |
| `compare_tasks` | 目录比对任务记录（状态、方式、扫描/云端/待上传/冲突/云端多出数量、说明、阶段与进度） |
| `compare_items` | 最近一次目录比对结果明细（本地路径、云端相对路径、大小、状态、说明） |
| `compare_directories` | 最近一次目录级差异列表（相对路径、`local_only`/`cloud_only` 状态、说明） |
| `runs` | 同步运行历史（开始/完成、处理数量、失败数、消息） |
| `logs` | 运行日志 |
| `counters` | 每日上传计数 |
| 其他 | 访问预算、通知等运行数据 |

启动时会自动执行建表与兼容迁移，例如为旧配置补全默认扩展名白名单、新增增量扫描字段等。

## 5. App 主要 API

所有 `/api/*` 接口默认需要管理员会话（除健康检查与登录接口外，按 `main.py` 实际鉴权为准）。

| 接口 | 说明 |
| --- | --- |
| `POST /api/login` 等 | 登录与会话 |
| `GET /api/health` | 服务版本与健康状态 |
| `GET /api/stats` | 总览：同步队列统计、最近运行、比对运行/排队状态、最近比对任务、磁盘等 |
| `POST /api/compare/start` | 触发目录比对；同步进行中时返回 `queued: true` 并排队 |
| `GET /api/compare/tasks` | 比对任务记录列表与当前运行/排队状态 |
| `GET /api/compare/result` | 最近一次比对结果明细（支持 `limit`，默认最多 10000 条）与文件计数，以及目录差异 `directories` / `directory_counts` / `directory_total` |
| `POST /api/compare/item/sync` | 对单条待上传/失败任务立即执行一次上传；忽略上传间隔与时间窗，仍遵守冷却、预算与每日上限 |
| `POST /api/compare/item/delete` | 仅从最近比对结果和待上传队列移除条目，不删除本地或云端文件 |
| `POST /api/cloud/folder/rename` | 按云端路径重命名单个文件夹（调用 storage `/v1/folders/rename`，校验目录、名称与同名冲突，不上传或删除文件） |
| `POST /api/sync/start` | 开始同步；队列为空时返回 409；比对进行中会排队等待 |
| `POST /api/sync/pause` / `resume` / `stop` | 暂停、继续、停止同步 |
| `GET /api/jobs`、`POST /api/jobs/retry`、`DELETE /api/jobs` | 查询、重试失败/冲突、清理同步任务 |
| `GET/PUT /api/config` | 读取/保存配置 |
| `/api/cloud/browse` | 云端目录浏览与按路径选择 |
| `/api/local/browse` | 本地挂载目录浏览 |
| `/api/auth/*`、`/api/account/*` | 115 扫码授权、账号健康与访问预算 |
| `/api/ai/*` | AI 助手状态与对话 |
| `/api/system/*` | 系统状态、日志、备份/维护、设置 |

### 错误与脱敏

- 日志和运行消息在返回前会使用 `storage.sanitize` / 路径脱敏，避免把本地绝对路径或授权信息直接暴露给前端与 AI 助手。
- API 错误统一返回 JSON `detail`；前端通过 `errorMessage` 展示并处理登录过期。

## 6. storage 内部接口（摘要）

storage 仅监听内部网络，所有 `/v1/*` 请求都要求 `X-Internal-Token` 与配置一致。

| 接口 | 说明 |
| --- | --- |
| `GET /v1/health` / `GET /v1/storage` | 健康状态、挂载根、监听状态与磁盘信息 |
| `POST /v1/scan` | 本地扫描；支持 `include_extensions`、`incremental`，返回文件、删除列表、是否全量等 |
| `GET /v1/local-browse` | 浏览本地挂载目录 |
| `GET /v1/cloud-list` | 读取云端目标目录快照（目录与文件列表） |
| `GET /v1/cloud-browse` 等 | 云端目录浏览 |
| `POST /v1/upload` / `POST /v1/hash` | 秒传/普通上传与本地文件哈希 |
| `POST /v1/delete` | 删除云端路径（受 App 删除策略控制） |
| `GET /v1/account` | 115 账号信息与连通性 |
| `POST /v1/settings` | 同步限速、分页大小、源子目录等设置 |

### 6.1 增量监听

- Linux 下 `watch_linux.go` 使用 `inotify_init1(CLOEXEC|NONBLOCK)` 递归添加监听，维护内存文件快照 `localWatch.files`。
- 监听事件标记 dirty 路径；`/v1/scan` 的 incremental 模式只重新检查 dirty 路径并处理删除。
- 首次全量扫描或手动全量扫描会刷新快照；监听不可用、快照缺失或事件队列溢出时自动回退全量扫描。
- 目录切换（`source_subdir`）会重置监听。

### 6.2 115 连接器与上传

- `client115.go` 负责 115 Open API 授权、Cookie/Token 管理、限速、重试与错误分类（授权失效、限流、云端错误等）。
- 上传前优先尝试秒传；不能秒传时按配置分片大小上传，并支持 staging 暂存与哈希缓存。
- 115 接口默认存在 1 秒调用间隔；完整云端目录快照需要逐目录读取，因此大目录首次比对耗时较长。
- storage 快照请求在控制台侧设置了较长超时（1800 秒），避免因目录多而提前中断。

## 7. 前端结构

- 单文件 `app/static/index.html`，包含内联 CSS 与原生 JavaScript，无前端构建步骤。
- 左侧导航：工作台、任务队列、账号与风控、同步配置、系统维护。
- 工作台：关键状态条、目录比对卡片、同步上传卡片、统计与最近运行。
- 任务队列：`比对任务`（比对结果列表 + 目录差异列表 + 比对任务记录，每行提供“立即同步”“删除”操作）与 `同步任务`（运行控制 + 队列列表）两个页签；比对任务与同步任务显示进度条与当前阶段。
- 右侧可收起实时轨：目录比对/同步上传快捷操作、当前状态、比对任务队列、同步任务队列、运行日志。
- 全系统悬浮 AI 助手：右下角悬浮按钮打开小窗，不占用独立页面；悬浮窗右下角可拖拽调整大小并记住尺寸，双击恢复默认。
- 高分屏：宽屏（≥1500px）放宽内容区上限，长文件路径允许换行完整展示。
- 轮询：实时轨展开时每 3 秒刷新 overview/jobs/logs/compare tasks，每 15 秒刷新 AI 状态；只在需要时请求较重数据。

## 8. 设计约束与后续方向

- 项目本身是通用的本地文件同步器，不限制文件类型；默认预设常见视频扩展名白名单（22 种），用户可自行增删，或清空扩展名白名单以同步任意类型文件。
- 当前版本实现本地 → 115 云端的单向同步流程；云端 → 本地下载、反向同步与双向同步尚未实现。
- 保留逐个上传、随机间隔、时间窗、限流冷却与请求预算，不引入 rclone 接管扫描或同步。
- 未来可优化点：云端目录快照的持久化缓存/增量刷新、多任务并发可视化进度、更细的 115 接口预算拆分等。
