# 部署指南

本文档说明如何在群晖 NAS（Container Manager / Docker Compose）或普通 Linux 主机上部署“115 本地文件同步器”。

## 1. 部署前准备

### 1.1 目录规划

建议在 NAS 上创建独立部署目录，例如：

```text
/volume1/docker/115-local-file-sync/
├── docker-compose.yml       # 从本仓库复制（已参数化，不含真实地址）
├── .env                     # 本机私有配置，不提交 Git
├── data/                    # 控制台数据库与配置（容器内 /data）
├── storage-data/            # storage 数据与暂存（容器内 /data）
└── source/                  # 可选：若待同步文件不在其他共享目录，可作为源目录
```

实际可把待同步文件目录放在任意共享目录，例如 `/volume1/files` 或 `/volume1/video`；在 `.env` 中通过 `SYNC115_SOURCE_DIR` 指定即可。控制台容器会以只读方式把它挂载到 storage 的 `/source`。

### 1.2 权限

- 查看共享目录的 UID/GID（群晖可在 SSH 中执行 `id` 或查看共享文件夹权限）。
- 在 `.env` 中填写：

```dotenv
SYNC115_UID=1026
SYNC115_GID=101
```

- `data/` 与 `storage-data/` 需要对该 UID/GID 可写；`source/` 只需可读。
- 若权限不一致会出现数据库无法写入、扫描不到文件或上传失败，请先用 `chown -R UID:GID data storage-data` 修正。

### 1.3 环境变量

复制示例文件：

```bash
cp .env.example .env
```

按实际环境填写：

| 变量 | 说明 | 示例 |
| --- | --- | --- |
| `SYNC115_BIND_ADDRESS` | Web 端口监听地址；局域网访问填 NAS 内网地址 | `192.168.x.x` 或 `127.0.0.1` |
| `SYNC115_WEB_PORT` | 宿主机 Web 端口 | `1108` |
| `SYNC115_DATA_DIR` | 控制台数据目录 | `/volume1/docker/115-local-file-sync/data` |
| `SYNC115_SOURCE_DIR` | 本地待同步文件源目录（只读挂载） | `/volume1/files` 或 `/volume1/video` |
| `SYNC115_STORAGE_DATA_DIR` | storage 数据目录 | `/volume1/docker/115-local-file-sync/storage-data` |
| `SYNC115_UID` / `SYNC115_GID` | 容器运行用户 | `1026` / `101` |
| `SYNC115_INTERNAL_TOKEN` | App 与 storage 内部通信令牌，必须为随机长字符串 | `openssl rand -hex 32` |
| `SYNC115_BASE_IMAGE` 等 | 无法直连 Docker Hub 时的镜像源 | 见 `.env.example` |

> 安全提醒：`SYNC115_INTERNAL_TOKEN` 一旦泄露，局域网内其他容器可能调用 storage 接口；请使用足够长的随机值，且不要提交 `.env`。默认监听 `127.0.0.1`，需要局域网访问时再改为内网地址，并建议配置反向代理与访问控制。

## 2. 启动服务

```bash
docker compose -f docker-compose.yml up -d --build
```

检查状态：

```bash
docker compose ps
docker compose logs -f --tail=100 sync115
docker compose logs -f --tail=100 sync115-storage
```

正常时：

- `sync115-storage` 先启动并通过 healthcheck；
- 启动日志出现“本地文件变更监听已启动（inotify）”；
- `sync115` 启动并监听容器内 `8080`；
- `docker compose ps` 中两个容器均为 `healthy` 或运行状态正常。

停止与重启：

```bash
docker compose stop
docker compose restart
docker compose down
```

> 更新镜像或删除容器不会影响 `data/` 与 `storage-data/` 中的数据；不要删除这两个目录。

## 3. 群晖 Container Manager 注意事项

- 群晖 Container Manager 的“项目”只有在通过 `.yml` 导入/创建项目时才会显示；直接 `docker compose up` 创建的项目可能只显示两个容器（`sync115` 与 `sync115-storage`），这是正常的。
- 如需在 Container Manager 中管理，请在“项目 → 新增”中选择部署目录下的 `docker-compose.yml`，并把 `.env` 放在同一目录。
- 若更新后看到两个容器但项目列表没有项目，仍可通过 SSH 使用 `docker compose` 命令管理。
- 首次拉取基础镜像若超时，请在 `.env` 中启用镜像源变量，或在 Docker 设置中配置代理/镜像加速。

## 4. 首次使用流程

1. 打开 `http://<NAS_IP>:1108`。
2. 进入“账号与风控 → 115 授权”，使用 115 App 扫码并确认。
3. 进入“同步配置 → 同步目录与目标”：
   - 本地挂载目录：选择 `/`（即容器的 `/source` 挂载根）或按路径选择子目录。
   - 云端目标目录：点击“按路径选择”，选择 115 网盘中的目标文件夹，确认后保存。
4. 按需调整“文件过滤与排除”：默认扩展名白名单预设常见视频格式；同步其他类型文件时添加对应扩展名，或清空“仅同步扩展名”白名单以同步所有文件。
5. 进入“工作台”，点击“目录比对”卡片的“立即比对”。
6. 在“任务队列 → 比对任务”查看比对结果列表、待上传数量和冲突项。
7. 确认无误后点击“开始同步”。首次全量比对和首批上传可能因 115 接口限速耗时较长，请耐心等待。
8. 如需自动运行，在“同步配置 → 比对计划 / 同步计划”中开启并设置检查间隔、全量校准间隔、上传间隔和时间窗。

## 5. 备份与升级

### 5.1 备份

需要备份的只有：

- 控制台数据目录：`data/`（SQLite 数据库、授权令牌、配置）
- 说明文档/环境文件：`.env`

`storage-data/` 一般只用于暂存和运行状态，可按需备份；`source/` 是只读源，不需要备份。

```bash
docker compose stop
tar -czf 115-local-file-sync-data-backup.tar.gz data .env
docker compose start
```

### 5.2 升级

```bash
# 在仓库目录拉取新版本或替换源码
docker compose -f docker-compose.yml up -d --build
docker compose logs -f --tail=100 sync115
```

- 数据库升级由控制台启动时自动完成（新增表/字段与一次性配置迁移）。
- 升级前建议先备份 `data/`。
- 升级后可在“系统维护 → 系统状态”确认 App 与 storage 版本均为新版本。

回滚时需同时回滚代码与备份的 `data/`（数据库结构可能已升级）。

## 6. 网络与安全建议

- 不要把 storage 的 8080 端口映射到宿主机；它只在内部网络供控制台调用。
- 控制台默认绑定 `127.0.0.1`。局域网使用时改为内网 IP，并避免直接暴露到公网。
- 如需远程访问，建议使用反向代理（HTTPS）+ 身份认证（如群晖应用门户、Authelia、Cloudflare Access 等）。
- 115 授权令牌保存在 `data/` 的 SQLite 中，请像密码一样保护该目录与备份文件。
- 通知 Webhook 与 AI API Key 均保存在数据库中，配置后不要在截图或日志中泄露。
- 请遵守当地法律法规与 115 平台规则，仅同步你有权处理的文件。

## 7. 故障排查

### 7.1 看不到 Web 页面

- `docker compose ps` 检查两个容器是否运行。
- 查看日志：`docker compose logs --tail=100 sync115`。
- 确认 `.env` 的 `SYNC115_BIND_ADDRESS` 与 `SYNC115_WEB_PORT` 是否允许从你的电脑访问。
- 群晖防火墙是否放行对应端口。

### 7.2 比对很慢或超时

- 115 接口默认每 1 秒最多发起一次请求，云端目录很多时完整云端快照需要数分钟。
- 控制台对云端快照请求设置了较长超时（1800 秒），一般不会因目录多而失败，但请耐心等待。
- 若网络不稳定或出现限流冷却，请等待冷却结束再试。
- “比对任务”会实时显示正在运行，完成后可在比对结果列表查看。

### 7.3 比对结果为空或待上传数量与预期不符

- 检查本地挂载目录是否正确（选择 `/` 代表整个 `/source`）。
- 检查“文件过滤与排除”的扩展名、路径包含、大小与时间过滤是否把目标文件过滤掉了。
- 检查云端目标目录是否选择正确；比对以目标目录下的相对路径为准。
- 本地与云端都存在同名且内容一致的文件会被计为“已存在/过滤”，不会进入待上传队列。
- 本地不存在、仅云端存在的文件会显示为“云端多出”，默认只忽略、不下载、不删除；可在比对结果中按状态筛选查看，未开启删除策略时不会删除云端文件。
- 本地有、云端没有的文件会显示为“待上传”；重复执行比对不会把已有的待上传任务清零，最新比对汇总会包含这些待上传文件。

### 7.4 上传失败或账号冷却

- 在“账号与风控”查看账号状态、访问预算与冷却说明。
- 115 授权过期时重新扫码授权。
- 检查 `limits` 的请求超时、API 调用间隔、单轮/每日上限和重试次数。
- 查看“系统维护 → 运行日志”和同步任务列表中的错误说明。

### 7.5 本地删除文件后云端没有删除

- 默认关闭删除策略。如需同步删除云端副本，请在“同步配置 → 覆盖与删除策略”中开启 `remote_delete`，并确认你理解其影响。
- 增量扫描会识别本地删除并移除待上传任务；是否删除云端文件由删除策略决定。
- 建议先保持关闭，确认比对结果与云端内容无误后再谨慎开启。

### 7.6 权限错误（Permission denied）

- 核对 `.env` 的 `SYNC115_UID` / `SYNC115_GID` 与宿主机目录权限是否一致。
- SQLite 文件、`storage-data/` 需要可写权限；源目录只需可读。
- 群晖 ACL 权限与 Linux 权限可能叠加，必要时用 `chown` 与共享文件夹权限同时调整。

## 8. 完全卸载

```bash
docker compose down
```

如需同时清理数据，手动删除部署目录下的 `data/`、`storage-data/` 与 `.env`（此操作不可恢复，请先备份）。
