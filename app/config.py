from __future__ import annotations

import copy
import os
import re
from dataclasses import asdict, dataclass, field, fields
from typing import Any

VIDEO_EXTENSIONS = [
    ".mp4", ".mkv", ".avi", ".mov", ".wmv", ".flv", ".ts", ".m2ts", ".mts",
    ".rmvb", ".rm", ".webm", ".m4v", ".mpg", ".mpeg", ".vob", ".iso",
    ".3gp", ".f4v", ".asf", ".tp", ".trp",
]

DEFAULT_CONFIG: dict[str, Any] = {
    "server": {"host": "0.0.0.0", "port": 8080, "web_password": ""},
    "storage": {
        "local_root": "/",
        "target_path": "/",
        "target_cid": "0",
        "preserve_tree": True,
        "cloud_page_size": 500,
        "max_cloud_folders": 10000,
        "incremental_enabled": True,
    },
    "filters": {
        "exclude_extensions": [".tmp", ".partial", ".crdownload"],
        "exclude_dir_keywords": ["@eaDir", "@SynoResource", "#recycle"],
        "include_extensions": list(VIDEO_EXTENSIONS),
        "include_paths": [],
        "min_file_size_mb": 0,
        "max_file_size_mb": 0,
        "min_age_minutes": 0,
    },
    "policies": {
        "overwrite_policy": "skip",
        "remote_delete": False,
    },
    "schedule": {
        "compare_enabled": False,
        "compare_window_enabled": False,
        "compare_window_start": "00:00",
        "compare_window_end": "23:59",
        "scan_poll_seconds": 30,
        "full_scan_hours": 24,
        "enabled": False,
        "interval_minutes": 60,
        "jitter_percent": 30,
        "window_enabled": False,
        "window_start": "01:00",
        "window_end": "07:00",
        "mode": "interval",
        "daily_time": "03:30",
    },
    "limits": {
        "min_interval_seconds": 30,
        "jitter_seconds": 30,
        "max_uploads_per_run": 0,
        "max_uploads_per_day": 0,
        "retry_max": 3,
        "request_timeout_seconds": 30,
        "api_interval_seconds": 1,
    },
    "auth": {
        "client_id_pool": ["100195161", "100195159", "100195157"],
        "poll_interval_seconds": 2,
    },
    "advanced": {
        "part_size_mb": 20,
        "hash_chunk_mb": 8,
        "stage_before_upload": False,
        "dry_run": False,
        "log_level": "INFO",
    },
    "health": {
        "enabled": True,
        "network_check_seconds": 30,
        "network_fail_threshold": 2,
        "account_check_minutes": 10,
        "probe_timeout_seconds": 15,
        "cooldown_minutes": 10,
        "max_cooldown_minutes": 120,
        "request_budget_per_hour": 120,
        "request_budget_per_day": 1200,
        "budget_warning_percent": 80,
    },
    "ai": {
        "enabled": False,
        "compare_match": True,
        "base_url": "",
        "model": "",
        "api_key": "",
        "timeout_seconds": 45,
        "max_log_lines": 80,
        "share_logs": True,
    },
    "notify": {
        "enabled": False,
        "webhook_url": "",
        "on_success": False,
        "on_failure": True,
        "on_auth_expired": True,
        "on_cooldown": True,
    },
}


@dataclass
class AppConfig:
    server: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["server"]))
    storage: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["storage"]))
    filters: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["filters"]))
    policies: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["policies"]))
    schedule: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["schedule"]))
    limits: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["limits"]))
    auth: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["auth"]))
    advanced: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["advanced"]))
    health: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["health"]))
    ai: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["ai"]))
    notify: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(DEFAULT_CONFIG["notify"]))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> AppConfig:
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in raw.items() if k in known})

    def merged(self) -> dict[str, Any]:
        result = copy.deepcopy(DEFAULT_CONFIG)
        for section, values in self.to_dict().items():
            result[section].update(values)
        return result


def _int(value: Any, name: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} 必须是整数")
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} 必须是整数") from exc
    if not minimum <= number <= maximum:
        raise ValueError(f"{name} 必须在 {minimum} 到 {maximum} 之间")
    return number


def _float(value: Any, name: str, minimum: float, maximum: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} 必须是数字") from exc
    if not minimum <= number <= maximum:
        raise ValueError(f"{name} 必须在 {minimum} 到 {maximum} 之间")
    return number


def _string_list(value: Any, name: str, max_items: int = 500) -> list[str]:
    if isinstance(value, str):
        value = value.splitlines()
    if not isinstance(value, list):
        raise ValueError(f"{name} 必须是列表")
    if len(value) > max_items:
        raise ValueError(f"{name} 最多 {max_items} 项")
    result = []
    for item in value:
        if not isinstance(item, str):
            raise ValueError(f"{name} 的每一项必须是文本")
        item = item.strip()
        if item:
            result.append(item)
    return list(dict.fromkeys(result))


def validate_config(raw: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError("配置必须是 JSON 对象")
    cfg = AppConfig.from_dict(raw).merged()
    server, storage = cfg["server"], cfg["storage"]
    filters, policies, schedule = cfg["filters"], cfg["policies"], cfg["schedule"]
    limits, auth, advanced = cfg["limits"], cfg["auth"], cfg["advanced"]
    health, ai, notify = cfg["health"], cfg["ai"], cfg["notify"]

    if not isinstance(server["host"], str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", server["host"]):
        raise ValueError("监听地址格式不正确")
    server["port"] = _int(server["port"], "监听端口", 1, 65535)
    if not isinstance(server["web_password"], str) or len(server["web_password"]) > 256:
        raise ValueError("网页密码最多 256 个字符")

    if not isinstance(storage["local_root"], str) or "\x00" in storage["local_root"] or len(storage["local_root"]) > 4096:
        raise ValueError("本地目录必须是有效的 POSIX 相对路径")
    local_root = storage["local_root"].strip().replace("\\", "/")
    if local_root in {"", "/", "/source"}:
        local_root = "/"
    elif local_root.startswith("/source/"):
        local_root = local_root[len("/source"):]
    local_parts = [part for part in local_root.split("/") if part not in {"", "."}]
    if any(part == ".." for part in local_parts):
        raise ValueError("本地目录不能包含 .. 路径")
    storage["local_root"] = "/" + "/".join(local_parts)
    target_path = storage["target_path"]
    if not isinstance(target_path, str) or "\x00" in target_path or len(target_path) > 4096:
        raise ValueError("目标目录必须是有效的 POSIX 相对路径")
    target_path = target_path.strip().replace("\\", "/")
    parts = [part for part in target_path.split("/") if part not in {"", "."}]
    if any(part == ".." for part in parts):
        raise ValueError("目标目录不能包含 .. 路径")
    storage["target_path"] = "/" + "/".join(parts)
    storage["target_cid"] = str(storage["target_cid"]).strip()
    if not re.fullmatch(r"\d{1,20}", storage["target_cid"]):
        raise ValueError("目标目录 CID 必须为数字")
    if not isinstance(storage["preserve_tree"], bool):
        raise ValueError("保留目录结构必须是布尔值")
    if not isinstance(storage.get("incremental_enabled", True), bool):
        raise ValueError("启用增量扫描必须是布尔值")
    storage["incremental_enabled"] = bool(storage.get("incremental_enabled", True))
    storage["cloud_page_size"] = _int(storage["cloud_page_size"], "云端分页大小", 1, 1000)
    storage["max_cloud_folders"] = _int(storage["max_cloud_folders"], "云端目录上限", 1, 1000000)

    filters["exclude_extensions"] = [
        ext.lower() if ext.startswith(".") else "." + ext.lower()
        for ext in _string_list(filters["exclude_extensions"], "排除扩展名")
    ]
    filters["exclude_dir_keywords"] = _string_list(filters["exclude_dir_keywords"], "排除目录关键字")
    filters["include_extensions"] = [
        ext.lower() if ext.startswith(".") else "." + ext.lower()
        for ext in _string_list(filters["include_extensions"], "仅同步扩展名")
    ]
    include_paths: list[str] = []
    for item in _string_list(filters["include_paths"], "仅同步目录"):
        cleaned = item.replace("\\", "/").strip("/")
        parts = [part for part in cleaned.split("/") if part not in {"", "."}]
        if any(part == ".." for part in parts):
            raise ValueError("仅同步目录不能包含 .. 路径")
        if parts:
            include_paths.append("/".join(parts))
    filters["include_paths"] = list(dict.fromkeys(include_paths))
    filters["min_file_size_mb"] = _int(filters["min_file_size_mb"], "最小文件大小（MB）", 0, 1048576)
    filters["max_file_size_mb"] = _int(filters["max_file_size_mb"], "最大文件大小（MB）", 0, 1048576)
    if filters["max_file_size_mb"] and filters["min_file_size_mb"] > filters["max_file_size_mb"]:
        raise ValueError("最小文件大小不能大于最大文件大小")
    filters["min_age_minutes"] = _int(filters["min_age_minutes"], "最小文件年龄（分钟）", 0, 43200)

    if policies["overwrite_policy"] not in {"skip", "replace"}:
        raise ValueError("覆盖规则只能是 skip 或 replace")
    if not isinstance(policies["remote_delete"], bool):
        raise ValueError("删除规则开关必须是布尔值")

    if not isinstance(schedule.get("compare_enabled", False), bool):
        raise ValueError("自动比对开关必须是布尔值")
    schedule["compare_enabled"] = bool(schedule.get("compare_enabled", False))
    if not isinstance(schedule.get("compare_window_enabled", False), bool):
        raise ValueError("比对时间窗开关必须是布尔值")
    schedule["compare_window_enabled"] = bool(schedule.get("compare_window_enabled", False))
    for key, label in [("compare_window_start", "比对时间窗开始"), ("compare_window_end", "比对时间窗结束")]:
        value = schedule.get(key)
        if not isinstance(value, str) or not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", value.strip()):
            raise ValueError(f"{label}格式应为 HH:MM")
        schedule[key] = value.strip()
    if schedule["compare_window_enabled"] and schedule["compare_window_start"] == schedule["compare_window_end"]:
        raise ValueError("比对时间窗开始和结束不能相同")
    if not isinstance(schedule["enabled"], bool):
        raise ValueError("自动同步开关必须是布尔值")
    if schedule["mode"] not in {"interval", "daily"}:
        raise ValueError("定时模式只能是 interval 或 daily")
    if not isinstance(schedule["daily_time"], str) or not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", schedule["daily_time"].strip()):
        raise ValueError("每日运行时间格式应为 HH:MM")
    schedule["daily_time"] = schedule["daily_time"].strip()
    schedule["interval_minutes"] = _int(schedule["interval_minutes"], "上传间隔（分钟）", 1, 43200)
    schedule["jitter_percent"] = _int(schedule["jitter_percent"], "随机浮动比例", 0, 100)
    if not isinstance(schedule.get("window_enabled", False), bool):
        raise ValueError("运行时间窗开关必须是布尔值")
    schedule["window_enabled"] = bool(schedule.get("window_enabled", False))
    for key, label in [("window_start", "时间窗开始"), ("window_end", "时间窗结束")]:
        value = schedule.get(key)
        if not isinstance(value, str) or not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", value.strip()):
            raise ValueError(f"{label}格式应为 HH:MM")
        schedule[key] = value.strip()
    if schedule["window_enabled"] and schedule["window_start"] == schedule["window_end"]:
        raise ValueError("时间窗开始和结束不能相同")
    schedule["scan_poll_seconds"] = _int(schedule.get("scan_poll_seconds", 30), "增量扫描检查间隔（秒）", 5, 3600)
    schedule["full_scan_hours"] = _int(schedule.get("full_scan_hours", 24), "全量扫描间隔（小时）", 0, 720)

    for key, low, high in [
        ("min_interval_seconds", 0, 86400),
        ("jitter_seconds", 0, 86400),
        ("max_uploads_per_run", 0, 1000000),
        ("max_uploads_per_day", 0, 1000000),
        ("retry_max", 0, 20),
        ("api_interval_seconds", 0, 3600),
    ]:
        limits[key] = _int(limits[key], key, low, high)
    limits["request_timeout_seconds"] = _int(limits["request_timeout_seconds"], "请求超时", 5, 600)

    auth["client_id_pool"] = _string_list(auth["client_id_pool"], "AppID 候选池", 100)
    if not auth["client_id_pool"]:
        raise ValueError("AppID 候选池不能为空")
    for client_id in auth["client_id_pool"]:
        if not re.fullmatch(r"\d{1,20}", client_id):
            raise ValueError(f"无效的 AppID：{client_id}")
    auth["poll_interval_seconds"] = _int(auth["poll_interval_seconds"], "扫码轮询间隔", 1, 30)

    advanced["part_size_mb"] = _int(advanced["part_size_mb"], "分片大小 MB", 1, 5120)
    advanced["hash_chunk_mb"] = _int(advanced["hash_chunk_mb"], "哈希分块 MB", 1, 128)
    if not isinstance(advanced["stage_before_upload"], bool):
        raise ValueError("上传前暂存必须是布尔值")
    if not isinstance(advanced["dry_run"], bool):
        raise ValueError("演练模式必须是布尔值")
    if advanced["log_level"] not in {"DEBUG", "INFO", "WARNING", "ERROR"}:
        raise ValueError("日志级别不正确")

    for key in ("enabled",):
        if not isinstance(health[key], bool):
            raise ValueError("账号健康检查开关必须是布尔值")
    for key, low, high in [
        ("network_check_seconds", 5, 3600),
        ("network_fail_threshold", 1, 10),
        ("account_check_minutes", 1, 1440),
        ("probe_timeout_seconds", 5, 120),
        ("cooldown_minutes", 1, 1440),
        ("max_cooldown_minutes", 1, 10080),
        ("request_budget_per_hour", 1, 100000),
        ("request_budget_per_day", 1, 1000000),
        ("budget_warning_percent", 10, 100),
    ]:
        health[key] = _int(health[key], key, low, high)
    if health["max_cooldown_minutes"] < health["cooldown_minutes"]:
        raise ValueError("最大冷却时间不能小于基础冷却时间")
    if health["request_budget_per_day"] < health["request_budget_per_hour"]:
        raise ValueError("每日访问预算不能小于每小时访问预算")

    for key in ("enabled", "compare_match", "share_logs"):
        if not isinstance(ai[key], bool):
            raise ValueError("AI 配置开关必须是布尔值")
    for key, maximum in (("base_url", 2048), ("model", 200), ("api_key", 4096)):
        if not isinstance(ai[key], str) or len(ai[key]) > maximum:
            raise ValueError(f"AI {key} 格式不正确")
        ai[key] = ai[key].strip()
    if ai["base_url"] and not re.fullmatch(r"https?://[^\s]+", ai["base_url"]):
        raise ValueError("AI base_url 必须是有效的 HTTP(S) 地址")
    if "\r" in ai["api_key"] or "\n" in ai["api_key"]:
        raise ValueError("AI API Key 格式不正确")
    ai["timeout_seconds"] = _int(ai["timeout_seconds"], "AI 请求超时", 1, 600)
    ai["max_log_lines"] = _int(ai["max_log_lines"], "AI 日志条数", 0, 1000)

    for key in ("enabled", "on_success", "on_failure", "on_auth_expired", "on_cooldown"):
        if not isinstance(notify[key], bool):
            raise ValueError("通知开关必须是布尔值")
    if not isinstance(notify["webhook_url"], str) or len(notify["webhook_url"]) > 2048:
        raise ValueError("通知 Webhook 地址格式不正确")
    notify["webhook_url"] = notify["webhook_url"].strip()
    if "\r" in notify["webhook_url"] or "\n" in notify["webhook_url"]:
        raise ValueError("通知 Webhook 地址格式不正确")
    if notify["webhook_url"] and not re.fullmatch(r"https?://[^\s]+", notify["webhook_url"]):
        raise ValueError("通知 Webhook 必须是有效的 HTTP(S) 地址")
    if notify["enabled"] and not notify["webhook_url"]:
        raise ValueError("开启通知时必须填写 Webhook 地址")
    return cfg


def data_dir() -> str:
    return os.environ.get("SYNC115_DATA_DIR", "/data")
