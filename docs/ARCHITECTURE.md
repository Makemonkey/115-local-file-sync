# 架构与数据流

## 1. 总体架构

“115 本地文件同步器”采用控制台与存储连接器分离的双容器架构：

| 组件 | 技术栈 | 职责 |
| --- | --- | --- |
| `sync115` | Python 3.12、FastAPI、SQLite、httpx | Web 界面、配置、比对任务、同步队列、调度、授权、风控、通知、AI 助手 |
| `sync115-storage` | Go 1.23 标准库 | 115 Open API 连接器、本地目录浏览/扫描、inotify 监听与长轮询事件推送、云端快照、秒传/上传、云端删除 |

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
    Watch[storage /v1/watch 长轮询事件] --> Debounce[去抖合并与同步规则过滤]
    Manual[手动增量处理/完整校准] --> Scan[storage 扫描本地变化或全量校准]
    Debounce --> Scan
    Scan --> Diff[与本地 files 表比对]
    Diff --> Snapshot[按需读取相关云端目录或完整快照]
    Snapshot --> Plan[生成差异计划]
    Plan --> Item[(compare_items 比对结果)]
    Plan --> Directory[(compare_directories 目录差异)]
    Plan --> Jobs[(jobs 同步任务队列)]
    Plan --> Task[(compare_tasks 比对任务)]
```

- 全量比对：重新扫描本地并替换 `files`，再读取完整云端快照生成队列与目录差异。启动、监听不可用、事件溢出、每日校准或手动完整校准会触发。
- 增量比对：App 通过 `/v1/watch` 长轮询接收 inotify 事件，去抖后先按同步规则过滤，再调用 incremental 扫描；仅本地删除或规则过滤的变化不访问云端。
- 保留目录结构时，新增/修改文件只读取相关云端父目录；增量结果仅更新受影响路径，不清空完整比对的其他结果。发现同内容候选但无法确认跨目录全局唯一时，暂停整理并等待完整校准。
- 比对结果会写入 `compare_items`，供 Web“比对结果列表”展示；同时生成/更新 `jobs` 中的待上传、冲突等任务。
- 目录级差异写入 `compare_directories`：`local_only` 表示本地目录在云端不存在，`cloud_only` 表示云端目录在本地不存在；目录页签支持按状态筛选与关键字搜索。
- 比对结果按云端相对路径分类：本地新增且云端缺失 → 待上传；本地与云端同路径 → 已存在，若大小/哈希不同则按覆盖策略标记冲突或待覆盖；仅云端存在 → 记为“云端多出”，默认不自动处理，开启删除策略时才会删除云端副本。
- 自动整理：对本地目标路径在云端缺失的文件，先在同字节大小的云端候选中按本地规则寻找；`ai.compare_match=true` 时 AI 可补充候选，但只有 `size + SHA1` 同时一致才确认同一文件。AI 未配置、调用失败或无法确认时自动降级本地规则，不阻塞普通处理。
- 候选确认且云端路径不同、目标无冲突时，自动执行云端文件 rename/move，随后刷新相关目录并重比对；有多个同内容候选、目标名冲突、哈希缺失或操作结果不确定时，记录冲突并暂停自动操作，不擅自选择、覆盖或删除。
- 当前自动整理仅覆盖文件级 rename/move；自动目录改名/移动尚未实现。手动目录重命名接口不等同于自动目录整理。
- AI 候选识别通过 `app/ai_assistant.py` 的 `match_duplicates()` 复用 OpenAI 兼容 `/chat/completions` 接口，要求模型只返回 JSON 映射并严格校验编号范围；文件路径仅作为匹配数据发送。
- 重复比对时会保留已有的待上传任务并准确计入汇总，不会出现“列表有待上传项但汇总为 0”的情况。
- 比对与自动整理阶段不会调用上传接口；旧版云端删除为独立显式策略，不属于自动整理。

### 2.2 同步上传（只消费队列，不比对）

```mermaid
flowchart LR
    Start[手动“开始同步”或变化后自动上传] --> Precheck[检查账号/网络/冷却/硬预算]
    Precheck --> Jobs[读取 pending 任务]
    Jobs --> Upload[逐个上传：秒传或普通上传]
    Upload --> Wait[遵守 API 调用间隔]
    Wait --> Next{还有待上传且未达上限?}
    Next -->|是| Upload
    Next -->|否| Done[记录 run 并通知]
```

- 同步只读取现有 `jobs` 队列，不会自动重新扫描本地或读取云端快照。
- 队列为空时手动开始同步会提示先执行目录比对。
- 上传遵守 API 调用间隔、冷却、单轮/每日上限与统一请求预算；旧上传随机间隔和时间窗已移除。
- `schedule.auto_upload` 默认开启；存在待上传任务时自动触发同步。关闭后仍更新队列，但不自动消费，只能手动开始。
- 手动开始不受自动开关限制，但仍遵守间隔、冷却、单轮/每日上限与请求预算。
- 自动匹配/整理本身不会删除云端文件。旧版云端删除默认关闭，只有显式开启独立策略后才会在对齐阶段删除云端多出文件。

### 2.3 互斥与排队

- 同步任务运行中触发比对：比对进入排队状态（`compare_queued=true`），等待当前同步结束后自动开始。
- 比对任务运行中触发同步：同步等待当前比对结束后开始消费最新队列。
- 编辑或清理队列类接口在比对/同步进行中会返回 409，避免并发修改冲突。
- 调度器为单进程 asyncio 任务：`_loop` 负责同步，`_compare_loop` 负责比对。

## 3. 调度模型

### 3.1 事件驱动与完整校准

`schedule` 仅保留以下字段，旧定时字段在配置校验时被丢弃：

- `watch_enabled`：本地监听开关，默认 `true`；关闭后仍支持手动处理和可选的定期完整校准。
- `event_debounce_seconds`：事件去抖时间，默认 3 秒，范围 1–60 秒。
- `auto_reconcile`：自动整理开关，默认 `true`；仅在哈希确认、候选唯一且目标无冲突时整理云端文件路径。
- `auto_upload`：自动上传开关，默认 `true`；关闭后只更新队列，不自动消费。
- `full_scan_hours`：可选定期完整校准间隔，默认 0（关闭），范围 0–720；设为正数后按小时全量校准。首次基线、监听不可用、事件溢出及手动校准不受此设置影响。云端外部改动无事件接口，需手动校准或启用该计划发现。

正常运行时不再自动执行每日完整校准。首次建立或缺少持久基线时会完整校准；手动“完整校准”和可选的 `full_scan_hours` 会刷新全部云端基线。watcher 不可用、事件日志溢出或 storage 重启时，只完整核对本地文件表，并仅刷新实际变化文件涉及的云端父目录，不自动遍历完整云端树。

### 3.2 上传调度

上传没有独立定时计划，由手动操作或自动上传开关触发。每个文件上传完成后遵守 `limits.api_interval_seconds`，并受统一请求预算、冷却和单轮/每日上限约束。旧 `enabled`、`interval_minutes`、`jitter_percent` 与时间窗字段不再存在。

### 3.3 云端快照缓存

`storage.snapshot_ttl_seconds` 控制云端目录快照复用时间，默认 300 秒，范围 0–86400；0 表示不缓存。增量处理只请求变化文件涉及的父目录并复用其缓存；完整校准读取整个目标目录。手动“立即比对”提交 `POST /api/compare/start {}`，“完整校准”提交 `{"full": true}` 并强制刷新快照。

### 3.4 限制与风控

- `limits.max_uploads_per_run` / `max_uploads_per_day`：单轮/每日上传上限（0 为不限制）。
- `limits.api_interval_seconds`：115 API 调用间隔；旧上传最小间隔字段不参与调度。
- `health`：账号/网络检查、冷却时间、每小时/每天请求预算与提醒线。
- 请求预算由 `access_budget.py` 统计，采用请求前预留、响应后结算的硬限额；自动比对和上传共享预算，触顶返回 429 与 `Retry-After`。`/v1/scan`、`/v1/local-browse`、`/v1/watch` 不消耗云端预算，内部请求日志记录 `storage /v1/...` 调用耗时。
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
| `POST /api/compare/start` | 触发目录处理；`{}` 为增量处理，`{full: true}` 为强制全量校准并刷新云端快照；同步进行中时返回 `queued: true` 并排队 |
| `GET /api/compare/tasks` | 比对任务记录列表与当前运行/排队状态 |
| `GET /api/compare/result` | 最近一次比对结果明细（支持 `limit`，默认最多 10000 条）与文件计数，以及目录差异 `directories` / `directory_counts` / `directory_total` |
| `POST /api/compare/item/sync` | 对单条待上传/失败任务立即执行一次上传；不等待自动调度，仍遵守冷却、预算与每日上限 |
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
| `POST /v1/scan` | 本地扫描；支持 `include_extensions`、`incremental`、`progress_id`，返回文件、删除列表、是否全量等；不消耗云端预算 |
| `GET /v1/cloud-progress` | 查询本地扫描或云端快照的当前路径及最近扫描项；配合 `/v1/scan` 的 `progress_id` 和 `/v1/cloud-list` 的 `progress_id` 使用 |
| `GET /v1/watch` | 长轮询 inotify 事件，参数 `after_version`、`timeout`，返回版本、路径、`full_required`、`watcher_ready`；不消费扫描变化 |
| `GET /v1/local-browse` | 浏览本地挂载目录；不消耗云端预算 |
| `GET /v1/cloud-list` | 读取云端目标目录快照（目录与文件列表） |
| `GET /v1/cloud-browse` 等 | 云端目录浏览 |
| `POST /v1/upload` / `POST /v1/hash` | 秒传/普通上传与本地文件哈希 |
| `POST /v1/delete` | 删除云端路径（受 App 删除策略控制） |
| `GET /v1/account` | 115 账号信息与连通性 |
| `POST /v1/settings` | 同步限速、分页大小、源子目录等设置 |

### 6.1 增量监听

- Linux 下 `watch_linux.go` 使用 `inotify_init1(CLOEXEC|NONBLOCK)` 递归添加监听，维护内存文件快照 `localWatch.files`。
- `watch_events.go` 保存有界版本事件日志（最多 1024 个事件、16384 个路径引用）；`/v1/watch` 按游标非消费读取事件，不影响 `/v1/scan` 的 dirty 路径消费。
- 无事件时请求等待至超时；watcher 不可用立即返回 `watcher_ready=false`，重启或游标过期返回 `full_required=true`。
- 监听事件标记 dirty 路径；`/v1/scan` 的 incremental 模式只重新检查 dirty 路径并处理删除。
- 首次全量扫描或手动全量扫描会刷新快照；监听不可用、快照缺失或事件队列溢出时自动回退全量扫描。目录切换会重置监听。

### 6.2 115 连接器与上传

- `client115.go` 负责 115 Open API 授权、Cookie/Token 管理、限速、重试与错误分类（授权失效、限流、云端错误等）。
- 上传前优先尝试秒传；不能秒传时按配置分片大小上传，并支持 staging 暂存与哈希缓存。
- 115 接口默认存在 1 秒调用间隔；完整云端目录快照需要逐目录读取，因此大目录首次比对耗时较长。
- storage 快照请求在控制台侧设置了较长超时（1800 秒），避免因目录多而提前中断。

## 7. 前端结构

- 单文件 `app/static/index.html`，包含内联 CSS 与原生 JavaScript，无前端构建步骤。
- 左侧导航：工作台、任务队列、账号与风控、同步配置、系统维护。
- 工作台：关键状态条、目录比对卡片、同步上传卡片、统计与最近运行。
- 任务队列：`比对任务`（比对结果列表 + 目录差异列表 + 比对任务记录，每行提供“立即同步”“删除”操作）与 `同步任务`（运行控制 + 队列列表）两个页签；比对任务显示进度条、当前阶段和最近扫描的本地/云端目录与文件，最多保留 12 条路径。
- 右侧可收起实时轨：目录比对/同步上传快捷操作、当前状态、比对任务队列、同步任务队列、运行日志。
- 全系统悬浮 AI 助手：右下角悬浮按钮打开小窗，不占用独立页面；悬浮窗右下角可拖拽调整大小并记住尺寸，双击恢复默认。
- 高分屏：宽屏（≥1500px）放宽内容区上限，长文件路径允许换行完整展示。
- 轮询：实时轨展开时每 3 秒刷新 overview/jobs/logs/compare tasks，每 15 秒刷新 AI 状态；只在需要时请求较重数据。

## 8. 设计约束与后续方向

- 项目本身是通用的本地文件同步器，不限制文件类型；默认预设常见视频扩展名白名单（22 种），用户可自行增删，或清空扩展名白名单以同步任意类型文件。
- 当前版本实现本地 → 115 云端的单向同步流程；云端 → 本地下载、反向同步与双向同步尚未实现。
- 保留逐个上传、API 调用间隔、限流冷却与统一硬预算控制，不引入 rclone 接管扫描或同步。
- 未来可优化点：云端目录快照的持久化缓存/增量刷新、多任务并发可视化进度、更细的 115 接口预算拆分等。
