"""doubao-manager 核心层：数据库、网关客户端、运行配置。

沿用 workbuddy 面板的分层：routers(接口) / services(逻辑) / web(静态前端)。
本文件等价于它的 services + config。
"""
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

GW_BASE = os.environ.get("GW_BASE", "http://127.0.0.1:8850").rstrip("/")
GW_KEY = os.environ.get("GW_KEY", "")
GW_ADMIN_TOKEN = os.environ.get("GW_ADMIN_TOKEN", "")  # 同机访问管理接口无需令牌，留空即可
ACCOUNTS_FILE = os.environ.get(
    "ACCOUNTS_FILE", "/opt/doubao2api/accounts.json"
)
DB_PATH = os.environ.get("DB_PATH", os.path.join(os.path.dirname(__file__), "panel.db"))
CONFIG_LOCK = threading.Lock()
ACCOUNTS_LOCK = threading.Lock()


def _atomic_write_secret(dst: str, text: str) -> None:
    """以 0600 权限创建唯一临时文件并原子替换目标文件，防止凭据文件短暂 0644 暴露与并发覆盖。"""
    dst_abs = os.path.abspath(dst)
    os.makedirs(os.path.dirname(dst_abs), exist_ok=True)
    tmp_path = f"{dst_abs}.{os.getpid()}.{threading.get_ident()}.tmp"
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        try:
            os.fchmod(fd, 0o600)
        except (AttributeError, OSError):
            pass
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp_path, dst_abs)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def update_config_json(mutator):
    """线程安全地读写并原子替换 config.json，防止并发操作互相覆盖。"""
    cfg_path = os.environ.get("DOUBAO2API_CONFIG", "/data/config.json")
    with CONFIG_LOCK:
        with open(cfg_path, "r", encoding="utf-8") as f:
            cfg = json.load(f)
        res = mutator(cfg)
        _atomic_write_secret(cfg_path, json.dumps(cfg, ensure_ascii=False, indent=2) + "\n")
        return res


# ---------------- 数据库 ----------------
def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """CREATE TABLE IF NOT EXISTS accounts(
            name TEXT PRIMARY KEY,
            cookie TEXT NOT NULL,
            device_id TEXT DEFAULT '',
            web_id TEXT DEFAULT '',
            note TEXT DEFAULT '',
            enabled INTEGER DEFAULT 1,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS req_logs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT DEFAULT (datetime('now','localtime')),
            model TEXT, status INTEGER, latency_ms INTEGER,
            chars INTEGER, conv TEXT, account TEXT, error TEXT
        )"""
    )
    cols = {r[1] for r in conn.execute("PRAGMA table_info(accounts)").fetchall()}
    if "local_app_id" not in cols:
        conn.execute("ALTER TABLE accounts ADD COLUMN local_app_id TEXT DEFAULT '582478'")
    if "proxy" not in cols:
        conn.execute("ALTER TABLE accounts ADD COLUMN proxy TEXT DEFAULT ''")
    if "priority" not in cols:
        conn.execute("ALTER TABLE accounts ADD COLUMN priority INTEGER DEFAULT 10")
    conn.commit()
    return conn


# ---------------- 网关调用 ----------------
_key_cache = {"key": "", "ts": 0.0}


def invalidate_service_key() -> None:
    """密钥变更/删除后立即清空缓存，避免测试台 60s 内继续使用已失效密钥。"""
    _key_cache["key"] = ""
    _key_cache["ts"] = 0.0


def resolve_service_key() -> str:
    """给面板自己调用 /v1/* 找一个可用密钥。

    优先级：GW_KEY 环境变量 → 面板/网关里已有的启用密钥 → 自动创建 "panel" 密钥。
    这样用户只配置 GW_BASE 也能在「测试台」直接对话（issue #2）。
    管理接口走回环免令牌，因此这里可以直接读 /admin/keys。
    """
    if GW_KEY:
        return GW_KEY
    now = time.time()
    if _key_cache["key"] and now - _key_cache["ts"] < 60:
        return _key_cache["key"]
    try:
        data = gw_json("GET", "/admin/keys")
        keys = [k for k in (data.get("keys") or []) if k.get("enabled") and k.get("key")]
        if not keys:
            created = gw_json("POST", "/admin/keys", {"name": "panel"})
            k = (created or {}).get("key") or {}
            if k.get("key"):
                keys = [k]
        if keys:
            _key_cache["key"] = keys[0]["key"]
            _key_cache["ts"] = now
            return _key_cache["key"]
    except Exception:  # noqa: BLE001
        pass
    return ""


def gw(method: str, path: str, body=None, timeout: int = 120):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(GW_BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if path.startswith("/admin/"):
        tok = GW_ADMIN_TOKEN
    else:
        tok = GW_KEY or resolve_service_key()
    if tok:
        req.add_header("Authorization", "Bearer " + tok)
    return urllib.request.urlopen(req, timeout=timeout)


def gw_error(e) -> str:
    """把网关返回的错误体提取成一句人话，供面板接口回传。"""
    try:
        raw = e.read().decode("utf-8", "ignore")
    except Exception:  # noqa: BLE001
        return f"网关 HTTP {getattr(e, 'code', '?')}"
    try:
        j = json.loads(raw)
        err = j.get("error") or {}
        msg = err.get("message") or j.get("message") or raw[:200]
        code = err.get("code") or ""
        if code == "no_keys":
            return "网关还没有任何分发密钥，请在「密钥」页生成一个后重试"
        if code == "invalid_api_key":
            return "网关拒绝了密钥（invalid_api_key）：请在「密钥」页确认密钥存在且已启用"
        return f"{msg}（{code}）" if code else msg
    except Exception:  # noqa: BLE001
        return raw[:200] or f"网关 HTTP {getattr(e, 'code', '?')}"


def gw_json(method: str, path: str, body=None, timeout: int = 30):
    try:
        with gw(method, path, body, timeout) as r:
            return json.loads(r.read().decode("utf-8", "ignore"))
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode("utf-8", "ignore"))
        except Exception:
            return {"error": {"message": f"网关 HTTP {e.code}"}}
    except Exception as e:  # noqa: BLE001
        return {"error": {"message": f"网关不可达: {e}"}}


# ---------------- 账号同步 ----------------
def sync_accounts() -> dict:
    """把面板启用的账号线程安全地原子写入 accounts.json（0600 权限），并让网关热加载。"""
    with ACCOUNTS_LOCK:
        conn = db()
        try:
            rows = conn.execute(
                "SELECT name,cookie,device_id,web_id,note,local_app_id,proxy,priority FROM accounts WHERE enabled=1 ORDER BY priority ASC, created_at ASC"
            ).fetchall()
        finally:
            conn.close()
        payload = {
            "accounts": [
                {
                    "name": r["name"],
                    "cookie": r["cookie"],
                    "device_id": r["device_id"],
                    "web_id": r["web_id"],
                    "note": r["note"],
                    "local_app_id": (r["local_app_id"] or "582478"),
                    "proxy": (r["proxy"] or ""),
                    "priority": int(r["priority"] if r["priority"] is not None else 10),
                }
                for r in rows
            ]
        }
        _atomic_write_secret(ACCOUNTS_FILE, json.dumps(payload, ensure_ascii=False, indent=2))
    return gw_json("POST", "/admin/reload")


def log_request(**kw) -> None:
    conn = db()
    try:
        conn.execute(
            "INSERT INTO req_logs(ts,model,status,latency_ms,chars,conv,account,error)"
            " VALUES(datetime('now','localtime'),?,?,?,?,?,?,?)",
            (
                kw.get("model", ""),
                kw.get("status", 0),
                kw.get("latency_ms", 0),
                kw.get("chars", 0),
                kw.get("conv", ""),
                kw.get("account", ""),
                kw.get("error", ""),
            ),
        )
        conn.commit()
    finally:
        conn.close()
