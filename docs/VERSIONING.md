# 版本号规则

本项目采用 [语义化版本 2.0.0](https://semver.org/lang/zh-CN/)（Semantic Versioning），版本号格式为：

```text
MAJOR.MINOR.PATCH
```

## 1. 版本号含义

| 部分 | 递增条件 | 示例 |
| --- | --- | --- |
| `MAJOR` | 不兼容的重大变更：配置格式/数据库结构不兼容、内部接口大改、需要手动迁移且无法自动升级 | `1.0.0 → 2.0.0` |
| `MINOR` | 向后兼容的新功能或明显增强 | `0.4.0 → 0.5.0` |
| `PATCH` | 向后兼容的问题修复、文档修正、性能小优化 | `0.4.0 → 0.4.1` |

补充约定：

- `0.y.z` 为开发迭代阶段，API/配置/界面仍可能调整；在此阶段破坏性变更通过递增 `MINOR` 并在 `CHANGELOG` 的“破坏性变更”中说明。
- 发布 `1.0.0` 后，任何破坏性变更都必须递增 `MAJOR`。
- 预发布版本使用 `-rc.N`（候选）或 `-beta.N`，例如 `0.5.0-rc.1`；预发布版本排在正式版之前。
- 构建元数据不用于排序，一般不在正式版本号中使用。
- 版本号唯一来源：`app/__init__.py` 中的 `__version__`。Web UI、`/api/health`、FastAPI 应用版本和 User-Agent 均从该值读取。
- Git 标签格式：`v` + 版本号，例如 `v0.4.0`。

## 2. 变更类型与提交约定

建议使用 Conventional Commits 风格的提交信息：

```text
feat: 新增功能
fix: 问题修复
docs: 文档
chore: 构建/依赖/杂项
refactor: 重构（不改变对外行为）
perf: 性能优化
```

示例：

```text
feat(compare): 拆分目录比对与同步上传队列
fix(scheduler): 修复手动触发事件丢失
docs: 补充群晖部署与版本规则
```

## 3. 当前版本

- 当前版本：`0.4.0`
- 版本定位：目录比对 / 同步上传拆分、比对结果列表、配置分区、调度修复、文档与开源仓库初始化。

## 4. 发布流程

1. 确认 `main` 分支工作区干净，测试/语法检查通过。
2. 更新 `app/__init__.py` 中的 `__version__`。
3. 更新 `CHANGELOG.md`：把 `Unreleased` 的内容移到新版本标题下，并填写日期（`YYYY-MM-DD`）。
4. 提交发布变更：

   ```bash
   git add app/__init__.py CHANGELOG.md
   git commit -m "chore(release): v0.4.0"
   ```

5. 创建带注释标签并推送：

   ```bash
   git tag -a v0.4.0 -m "v0.4.0"
   git push origin main
   git push origin v0.4.0
   ```

6. 在 GitHub Releases 中基于该标签发布说明（可直接引用 `CHANGELOG.md` 对应条目）。
7. 部署到 NAS 后，在“系统维护 → 系统状态”确认前端显示的版本号与标签一致。

## 5. CHANGELOG 维护规则

- 使用 `CHANGELOG.md` 的 `Unreleased` 区域记录尚未发布的变更。
- 分类建议：新增（Added）、变更（Changed）、修复（Fixed）、安全（Security）、文档（Docs）、破坏性变更（Breaking）。
- 每次发布时把 `Unreleased` 内容整理到对应版本标题下；不要删除历史版本记录。
- 面向用户的变更应写清楚影响，例如配置字段变更、默认值变化、数据库迁移说明。

## 6. 分支与发布策略

- `main`：始终可部署的稳定分支，发布标签打在 `main` 上。
- 功能/修复分支建议命名为 `feat/...`、`fix/...`、`docs/...`，通过 PR 合并到 `main`。
- 紧急修复可从 `main` 创建 `fix/...` 分支，发布 `PATCH` 版本。
- 发布后如发现严重问题，优先发布新的 `PATCH` 版本，不修改已推送的版本标签。

## 7. 版本兼容性说明

- 数据库迁移在应用启动时自动执行；在 `0.y.z` 阶段仍建议升级前备份 `data/`。
- 配置项只增不删；废弃字段保留兼容读取，并在 `CHANGELOG` 中标注。
- 环境变量名保持稳定（`SYNC115_*`），新增变量在 `.env.example` 中给出说明和默认值。
- 内部 storage 接口仅在双容器同时升级时保证兼容；请使用同一版本的镜像一起重建。
