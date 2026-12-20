# 115 本地文件同步器

面向 NAS 的 115 网盘文件同步控制台，提供目录比对、队列上传、过滤规则、115 授权、风控与系统维护等 Web 管理能力。项目采用双容器架构，包含 Python FastAPI 控制台与 Go 编写的 115 存储连接器。

- GitHub 仓库：<https://github.com/Makemonkey/115-local-file-sync>
- 当前版本：`v0.5.0`
- 运行形态：Docker Compose 双容器（`sync115` 控制台 + `sync115-storage` 存储连接器）
- 当前同步方向：本地文件目录 → 115 云端目标目录（单向）；反向下载与双向同步尚未实现
- 适用文件类型：通用文件同步；默认扩展名白名单预设常见视频格式，可自行增删或留空以同步任意文件

## 同步方向与当前范围

- **已实现**：本地文件目录 → 115 网盘目标目录的单向同步流程，包括目录比对、待上传队列与逐个上传。
- **尚未实现**：115 网盘 → 本地下载、反向同步、双向同步以及双向场景下的冲突合并。
- 覆盖已有云端文件、删除云端多余文件、同步时间窗与限速等属于可配置策略，不等同于反向同步能力。

## 已实现功能

### 目录比对

- **独立比对流程**：手动点击“立即比对”或按比对计划自动扫描本地文件，并读取 115 云端目标目录快照。
- **差异分类**：按本地与云端目标目录的相对路径核对，生成待上传、已存在、冲突、云端多出等结果，写入 `compare_tasks` 与 `compare_items`。
- **比对结果列表**：在 Web“任务队列 → 比对任务”查看完整结果，支持状态筛选、路径/说明搜索、汇总徽章与比对任务记录。
- **增量扫描**：Linux 下使用 inotify 递归监听本地目录，支持新增、修改、删除；定期全量扫描负责校准漏掉的变化。
- **比对计划**：可配置自动比对、增量检查间隔、全量扫描/云端校准间隔、比对时间窗；手动比对不受时间窗限制。
- **与同步互斥**：同步进行中点击“立即比对”会排队，等待同步完成后自动执行；比对进行中点击“开始同步”会等待比对结束。

### 同步上传

- **只消费队列**：仅处理比对生成的待上传任务，队列为空时会提示先执行目录比对。
- **逐个上传**：支持 115 秒传优先，无法秒传时按分片上传；默认保留本地目录结构，也可选择扁平上传。
- **节奏控制**：每个文件上传完成后按“上传间隔 ± 随机浮动”等待下一个；支持同步时间窗、单轮上传上限、每日上传上限。
- **风控与预算**：保留限流冷却、每小时/每天请求次数上限、API 调用间隔、失败重试、授权失效提醒。
- **运行控制**：支持手动开始、暂停、继续、停止；记录运行历史与日志；可选演练模式（dry-run）只走流程不实际上传。
- **通知**：可选 Webhook 通知同步完成、授权失效与同步失败（默认关闭）。

### 过滤与策略

- **扩展名**：`include_extensions` 为“仅同步扩展名”白名单；清空后不限制扩展名，可同步任意文件类型。
- **排除规则**：支持排除扩展名（如 `.tmp`、`.partial`）、排除目录关键字（如 `@eaDir`、`#recycle`）。
- **路径与大小/时间过滤**：支持仅同步指定子目录、最小/最大文件大小、最小文件年龄，避免同步未写完的文件。
- **覆盖策略**：云端同一路径已有同名文件但大小/哈希不同时，可选跳过并标记冲突（默认），或选择覆盖上传。
- **删除策略**：云端比本地多出的文件默认保留，不执行下载或删除；开启“删除云端多余文件”策略后会删除这些云端副本。

### 账号与系统

- **115 扫码授权**：在 Web 内完成授权、查看账号健康状态与访问预算说明。
- **配置分区**：同步配置拆分为“目录比对”和“同步上传”，包含独立“比对计划 / 同步计划 / 上传与请求限制”分区；AI 设置、通知与系统高级集中在“系统维护 → 系统设置”。
- **Web 控制台**：工作台提供目录比对与同步上传卡片；任务队列拆分比对任务/同步任务；右侧可收起实时轨展示当前状态、快捷操作、队列与运行日志。
- **全系统悬浮 AI 助手**：需要配置兼容 OpenAI 接口的服务后使用。
- **系统维护**：系统状态、日志、备份/维护与系统设置。

## 架构概览

```mermaid
flowchart LR
    Browser[浏览器 Web UI] --> App[sync115 控制台<br/>FastAPI + SQLite]
    App -->|X-Internal-Token| Storage[sync115-storage<br/>Go 存储连接器]
    Storage -->|只读挂载| Local[(本地文件目录)]
    Storage -->|115 Open API| Cloud[(115 云端目标目录)]
    App --> DB[(SQLite 数据)]
    App -.可选.-> AI[AI 分析接口]
    App -.可选.-> Hook[通知 Webhook]
```

- `sync115`：提供 Web 页面、配置管理、比对任务、同步队列、调度、授权、风控、通知和 AI 助手。
- `sync115-storage`：封装 115 Open API，负责本地目录浏览与扫描、inotify 增量监听、云端快照、秒传/上传、云端删除等。
- 两个容器通过内部网络通信，请求携带共享令牌 `SYNC115_INTERNAL_TOKEN`；storage 不直接暴露到宿主机。

更详细的数据表、接口和流程说明见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

## 快速开始（Docker Compose）

### 1. 准备环境

- 一台可运行 Docker 与 Docker Compose 的 NAS 或 Linux 主机（群晖 Container Manager 可用）。
- 已授权的 115 账号（在控制台内扫码授权）。
- 待同步的本地文件目录，挂载到 storage 容器的 `/source`（只读）。

### 2. 配置环境变量

```bash
cp .env.example .env
```

编辑 `.env`，至少修改：

```dotenv
SYNC115_BIND_ADDRESS=127.0.0.1
SYNC115_WEB_PORT=1108
SYNC115_DATA_DIR=./data
SYNC115_SOURCE_DIR=./source
SYNC115_STORAGE_DATA_DIR=./storage-data
SYNC115_INTERNAL_TOKEN=请替换为随机长字符串
```

- 随机令牌可用 `openssl rand -hex 32` 生成。
- `.env` 不会进入 Git 仓库，也不会被复制进 Docker 镜像。
- 若 NAS 无法直连 Docker Hub，可在 `.env` 中使用镜像源基础镜像（示例已给出）。

### 3. 启动

```bash
docker compose -f docker-compose.yml up -d --build
```

启动后访问 `http://<宿主机地址>:<SYNC115_WEB_PORT>`。

群晖 NAS 上的详细部署、权限、升级与排错步骤见 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)。

### 4. 首次配置

1. 打开“账号与风控 → 115 授权”，扫码登录 115 账号。
2. 打开“同步配置 → 同步目录与目标”，选择本地挂载目录与云端目标目录（按路径选择）。
3. 按需调整“文件过滤与排除”：默认仅保留常见视频扩展名；同步其他类型文件时增加对应扩展名，或清空“仅同步扩展名”以同步所有文件。
4. 在“工作台”点击“目录比对”的“立即比对”，等待比对完成并在“任务队列 → 比对任务”查看结果列表。
5. 确认待上传列表无误后，在“工作台”或实时轨点击“开始同步”；同步只会消费待上传队列。
6. 如需自动运行，分别在“比对计划”和“同步计划”中开启自动比对/自动同步并设置时间窗与间隔。

## 目录结构

```text
115-sync/
├── app/                    # FastAPI 控制台（Python 3.12）
│   ├── main.py             # API 与页面入口
│   ├── sync.py             # 目录比对与同步调度
│   ├── db.py               # SQLite 数据与迁移
│   ├── config.py           # 默认配置与校验
│   ├── storage.py          # storage 内部客户端
│   ├── cloud115.py         # 115 授权与云端接口
│   ├── health.py           # 账号健康与冷却
│   ├── access_budget.py    # 请求预算
│   ├── ai_assistant.py     # 悬浮 AI 助手
│   ├── notify.py           # 通知
│   └── static/index.html   # 单文件中文 Web 界面
├── storage/                # Go 存储连接器
│   ├── main.go             # 路由与启动
│   ├── client115.go        # 115 Open API 客户端
│   ├── files.go            # 扫描与云端快照
│   ├── local.go            # 本地目录与过滤
│   ├── watch_linux.go      # inotify 增量监听
│   ├── uploads.go          # 上传与秒传
│   └── oss.go              # 上传分片辅助
├── docs/                   # 文档
├── docker-compose.yml      # 双容器编排（环境变量参数化）
├── Dockerfile              # 控制台镜像
├── Dockerfile.storage      # 存储连接器镜像
├── .env.example            # 环境变量示例
├── CHANGELOG.md            # 变更记录
└── requirements.txt        # Python 依赖
```

## 配置说明（摘要）

所有配置均可在 Web 界面修改并持久化到 SQLite。完整字段与默认值见 `app/config.py` 以及界面内字段说明。

| 分区 | 作用 |
| --- | --- |
| `storage` | 本地挂载目录、云端目标路径/CID、保留目录结构、云端分页、增量开关 |
| `filters` | 仅同步扩展名白名单（默认预设常见视频格式，可清空或自定义）、排除扩展名、排除目录关键字、路径包含、大小与时间过滤 |
| `policies` | 同名不同内容时的覆盖策略（跳过/覆盖）、是否删除云端多余文件（默认关闭） |
| `schedule`（比对） | 自动比对开关、增量检查间隔、全量扫描与云端校准间隔、比对时间窗 |
| `schedule`（同步） | 自动同步开关、上传间隔、随机浮动、同步时间窗 |
| `limits` | 最小间隔、单轮/每日上传上限、重试次数、请求超时、API 调用间隔 |
| `health` | 账号/网络检查、冷却时间、每小时/每天请求预算与提醒线 |
| `auth` | 115 授权轮询间隔与 AppID 候选池 |
| `advanced` | 分片大小、哈希分块、暂存开关、演练模式、日志级别 |
| `ai` / `notify` | AI 助手与 Webhook 通知（均默认关闭） |

> 提示：115 接口默认有 1 秒调用间隔；云端目录很多时，一次完整云端目录快照可能需要数分钟，这是正常的限速保护。仅本地删除的增量比对不需要读取云端，会很快；发现新增或修改文件时仍会读取云端目录进行核对。

## 本地开发

### 控制台（Python）

```bash
python -m venv .venv
. .venv/Scripts/activate   # Linux/macOS 使用 source .venv/bin/activate
pip install -r requirements.txt
python -m app
```

### storage（Go）

```bash
cd storage
go build ./...
go test ./...
```

> 说明：控制台通过环境变量 `SYNC115_STORAGE_URL` 访问 storage；默认容器内地址为 `http://sync115-storage:8080`。本地开发时可先单独运行 storage 并设置该变量。

## 版本与变更记录

- 版本号采用语义化版本 `MAJOR.MINOR.PATCH`，唯一来源为 `app/__init__.py` 中的 `__version__`。
- 新功能递增 `MINOR`，问题修复和文档调整递增 `PATCH`，`1.0.0` 之后的不兼容变更递增 `MAJOR`；开发阶段 `0.y.z` 的破坏性调整通过递增 `MINOR` 说明。
- 每个版本用 Git 标签 `vX.Y.Z` 标记，面向用户的变更统一记录在 [CHANGELOG.md](CHANGELOG.md)。
- 是否创建 GitHub Release 是可选的：不创建 Release 时，版本历史以 `CHANGELOG.md` + Git 标签为准；创建 Release 只是把对应版本的更新说明展示在 GitHub Releases 页面。

## 安全与隐私

- 不要把 `.env`、数据库、115 授权令牌、AI API Key、Webhook 地址提交到 Git。
- `.gitignore` 已排除 `.env`、本地数据目录和缓存；`.dockerignore` 同样排除 `.env*` 与文档目录。
- 仓库内的 `docker-compose.yml` 不包含真实内网地址和 NAS 路径，均通过环境变量注入；请在部署机的 `.env` 中填写。
- 默认把 Web 端口绑定到 `127.0.0.1`，如需局域网访问请在 `.env` 中显式修改 `SYNC115_BIND_ADDRESS`，并建议通过反向代理加 HTTPS 与访问控制。
- 请遵守当地法律法规与 115 平台规则，仅同步你有权处理的文件。

## 文档

- [部署指南（含群晖 NAS）](docs/DEPLOYMENT.md)
- [架构与数据流](docs/ARCHITECTURE.md)
- [变更记录](CHANGELOG.md)

## 许可证

当前仓库未附带开源许可证文件；如需公开分发或商用，请先补充合适的 `LICENSE`。
