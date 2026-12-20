# 115 影视同步台

面向 NAS 的 115 网盘视频同步控制台：把本地视频目录中的影视文件逐个、可控、可恢复地同步到 115 云端。项目采用双容器架构，包含 Python FastAPI 控制台与 Go 编写的 115 存储连接器，提供一个中文 Web 界面用于目录比对、同步队列、授权、风控和系统维护。

- 当前版本：`v0.4.0`（版本规则见 [docs/VERSIONING.md](docs/VERSIONING.md)）
- 运行形态：Docker Compose 双容器（`sync115` 控制台 + `sync115-storage` 存储连接器）
- 同步方向：本地视频目录 → 115 云端目标目录
- 默认只处理视频文件，不处理字幕、图片等小文件

## 功能特性

### 目录比对与同步上传分离

- **目录比对**：扫描本地视频、读取 115 云端目录，给出待上传、已存在、冲突、云端多出等差异，并直接更新同步文件列表；比对本身不会上传文件。
- **同步上传**：只消费比对生成的待上传队列，逐个上传视频文件，不会在同步时自动重新比对。
- **互斥协调**：同步任务进行中点击“立即比对”会排队，等待同步完成后自动开始；比对进行中点击“开始同步”也会等待比对完成。
- **比对结果展示**：任务队列页提供“比对任务 / 同步任务”两个分区，可查看比对结果列表、状态筛选、搜索、比对任务记录和同步队列。
- **增量扫描**：storage 使用 Linux inotify 递归监听本地目录，支持新增、修改、删除；按间隔执行全量扫描校准。
- **逐个上传与节奏控制**：每个文件上传完成后按“上传间隔 ± 随机浮动”等待下一个文件；支持同步时间窗和单轮/每日上传上限。
- **安全兜底**：保留限流冷却、每小时/每天请求次数上限、失败重试、授权失效提醒和手动暂停/继续/停止。

### 配置分区

- 目录比对：同步目录与目标、文件过滤与排除、覆盖与删除策略、比对计划（自动比对、增量检查间隔、全量校准间隔、比对时间窗）。
- 同步上传：同步计划（自动同步、上传间隔、同步时间窗）、上传与请求限制、账号风控。
- AI 设置、通知与系统高级位于“系统维护 → 系统设置”。

### 其他能力

- 115 扫码授权、账号健康状态与访问预算说明。
- 工作台与实时轨：实时状态、快捷操作、比对任务、同步任务、运行日志。
- 全系统悬浮 AI 分析助手（需要配置兼容 OpenAI 接口的服务）。
- 通知 webhook（可选，默认关闭）。
- 演练模式（dry-run），只走流程不实际上传。

## 架构概览

```mermaid
flowchart LR
    Browser[浏览器 Web UI] --> App[sync115 控制台<br/>FastAPI + SQLite]
    App -->|X-Internal-Token| Storage[sync115-storage<br/>Go 存储连接器]
    Storage -->|只读挂载| Local[(本地视频目录)]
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
- 本地视频目录，挂载到 storage 容器的 `/source`（只读）。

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
3. 确认“文件过滤与排除”只保留需要的视频扩展名。
4. 在“工作台”点击“目录比对”，等待比对完成并在“任务队列 → 比对任务”查看结果列表。
5. 确认待上传列表无误后，在“工作台”或实时轨点击“开始同步”。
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
| `filters` | 视频扩展名白名单、排除扩展名、排除目录关键字、路径包含、大小与时间过滤 |
| `policies` | 同名不同内容时的覆盖策略（跳过/覆盖）、是否删除云端多余文件 |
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

## 版本规则

本项目采用语义化版本 `MAJOR.MINOR.PATCH`，版本号唯一来源为 `app/__init__.py` 中的 `__version__`。详细规则、发布流程与提交约定见 [docs/VERSIONING.md](docs/VERSIONING.md)。

- 当前主版本：`0.y.z`（开发与迭代阶段）
- 新功能：递增 `MINOR`
- 问题修复：递增 `PATCH`
- 破坏性变更：递增 `MAJOR`（进入 `1.0.0` 后）

## 安全与隐私

- 不要把 `.env`、数据库、115 授权令牌、AI API Key、Webhook 地址提交到 Git。
- `.gitignore` 已排除 `.env`、本地数据目录和缓存；`.dockerignore` 同样排除 `.env*` 与文档目录。
- 仓库内的 `docker-compose.yml` 不包含真实内网地址和 NAS 路径，均通过环境变量注入；请在部署机的 `.env` 中填写。
- 默认把 Web 端口绑定到 `127.0.0.1`，如需局域网访问请在 `.env` 中显式修改 `SYNC115_BIND_ADDRESS`，并建议通过反向代理加 HTTPS 与访问控制。
- 不要将本项目用于同步无权限传播的影视资源；请遵守当地法律法规与 115 平台规则。

## 文档

- [部署指南（含群晖 NAS）](docs/DEPLOYMENT.md)
- [架构与数据流](docs/ARCHITECTURE.md)
- [版本号规则](docs/VERSIONING.md)
- [变更记录](CHANGELOG.md)

## 许可证

当前仓库未附带开源许可证文件；如需公开分发或商用，请先补充合适的 `LICENSE`。
