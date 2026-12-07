"""Fetch live Doubao Work (office mode) models and reasoning levels from Doubao SSR."""
from __future__ import annotations

import http.client
import json
import os
import re
import socket
import ssl
import urllib.parse
from pathlib import Path

from . import core, proxy_util

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

KNOWN_KEY_TO_ID = {
    "9": "auto",
    "seed-lite-7b": "doubao-2.1-lite",
    "5": "doubao-2.1-pro",
    "person-deepseek-v4-1-flash-261017": "deepseek-v4-flash",
    "person-deepseek-v4-pro-ga-260813": "deepseek-v4-pro",
    "person-glm-5-4": "glm-5.4",
    "person-qwen4-max": "qwen-4-max",
    "person-kimi-k3-1-pro-261111": "kimi-k3.1-pro",
    "person-kimi-k3-1-pro-highspeed-261111": "kimi-k3.1-pro-fast",
    "person-kimi-k3-261111": "kimi-k3",
    "person-glm-5-3-261111": "glm-5.3",
    "person-glm-5-3-flash-261111": "glm-5.3-flash",
    "person-qwen3-8-max": "qwen-3.8-max",
    "person-qwen3-8-flash": "qwen-3.8-flash",
    "person-minimax-m4": "minimax-m4",
    "person-step-5": "step-5",
    "person-mimo-v2-6-pro": "mimo-v2.6-pro",
    "person-mimo-v2-6-flash": "mimo-v2.6-flash",
}

LEVEL_TO_CN = {
    8: "自动",
    3: "低",
    4: "中",
    5: "高",
    6: "极高",
    7: "最高",
}


class _IPv4HTTPSConnection(http.client.HTTPSConnection):
    def connect(self):
        infos = socket.getaddrinfo(self.host, self.port, socket.AF_INET, socket.SOCK_STREAM)
        if not infos:
            return super().connect()
        af, socktype, proto, _, sa = infos[0]
        sock = socket.socket(af, socktype, proto)
        sock.settimeout(self.timeout)
        sock.connect(sa)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


def _slugify(key: str, display: str) -> str:
    if key in KNOWN_KEY_TO_ID:
        return KNOWN_KEY_TO_ID[key]
    s = display.strip().lower()
    s = s.replace("豆包", "doubao").replace("高速", "fast").replace("自动", "auto")
    s = re.sub(r"[^a-z0-9.]+", "-", s).strip("-")
    if s:
        return s
    k = re.sub(r"^person-", "", key.strip().lower())
    k = re.sub(r"-\d{6}$", "", k)
    return re.sub(r"[^a-z0-9.-]+", "-", k).strip("-") or key


def _end_of_json(src: str, start: int) -> int:
    depth = 0
    quoted = False
    escaped = False
    for i in range(start, len(src)):
        c = src[i]
        if escaped:
            escaped = False
            continue
        if quoted and c == "\\":
            escaped = True
            continue
        if c == '"':
            quoted = not quoted
            continue
        if quoted:
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    return -1


def _pick_cookie() -> str:
    conn = core.db()
    try:
        row = conn.execute("SELECT cookie FROM accounts WHERE enabled=1 ORDER BY created_at LIMIT 1").fetchone()
        if row and row["cookie"]:
            return str(row["cookie"])
    finally:
        conn.close()
    p = Path(core.ACCOUNTS_FILE)
    if p.exists():
        try:
            accs = json.loads(p.read_text(encoding="utf-8")).get("accounts") or []
            for a in accs:
                if a.get("cookie") and "REPLACE_ME" not in str(a.get("cookie")):
                    return str(a["cookie"])
        except Exception:
            pass
    return ""  # 匿名访问 /chat/ 也可拉取最新豆包工作模型清单


def _fetch_chat_html(cookie: str) -> str:
    ctx = ssl.create_default_context()
    conn = proxy_util.ProxiedIPv4HTTPSConnection("www.doubao.com", 443, timeout=20, context=ctx, proxy_url=proxy_util.get_global_proxy())
    try:
        conn.request(
            "GET",
            "/chat/",
            headers={
                "Host": "www.doubao.com",
                "User-Agent": USER_AGENT,
                **({"Cookie": cookie} if cookie else {}),
                "Accept": "text/html,application/xhtml+xml",
                "Accept-Encoding": "identity",
            },
        )
        resp = conn.getresponse()
        body = resp.read(6 * 1024 * 1024)
        if not (200 <= resp.status < 300):
            raise RuntimeError(f"请求豆包首页失败 HTTP {resp.status}")
        return body.decode("utf-8", "replace")
    finally:
        conn.close()


def _parse_office_models(html: str) -> list[dict]:
    idx = html.find('"modeSelectData"')
    if idx < 0:
        raise RuntimeError("未在豆包页面中找到 modeSelectData（Cookie 可能已失效，请重新登录）")
    brace = html.find("{", idx + len('"modeSelectData"'))
    end = _end_of_json(html, brace) if brace >= 0 else -1
    if end < 0:
        raise RuntimeError("解析 modeSelectData JSON 失败")
    data = json.loads(html[brace:end])

    seen_keys: dict[str, dict] = {}
    order: list[str] = []

    def walk(v, depth=0):
        if depth > 20:
            return
        if isinstance(v, list):
            for c in v:
                walk(c, depth + 1)
        elif isinstance(v, dict):
            key = v.get("model_item_key")
            modes = v.get("conversation_mode_list")
            if (
                isinstance(key, str)
                and key
                and isinstance(v.get("name"), str)
                and v.get("name")
                and isinstance(modes, list)
                and "office" in [str(x) for x in modes]
            ):
                extra = v.get("model_extra_params") or {}
                if isinstance(extra, str):
                    try:
                        extra = json.loads(extra)
                    except Exception:
                        extra = {}
                if not isinstance(extra, dict):
                    extra = {}
                eff_cfg = v.get("reasoning_effort_config") or {}
                opts = eff_cfg.get("option_list") or []
                levels: list[str] = []
                for opt in opts:
                    if isinstance(opt, dict):
                        nm = str(opt.get("name") or "").strip()
                        if not nm and opt.get("level") in LEVEL_TO_CN:
                            nm = LEVEL_TO_CN[opt["level"]]
                        if nm and nm not in levels:
                            levels.append(nm)
                def_lvl = eff_cfg.get("default_level")
                default_effort = ""
                for opt in opts:
                    if isinstance(opt, dict) and opt.get("level") == def_lvl:
                        default_effort = str(opt.get("name") or LEVEL_TO_CN.get(def_lvl, "")).strip()
                        break
                if not default_effort and isinstance(def_lvl, int):
                    default_effort = LEVEL_TO_CN.get(def_lvl, "")
                tags = [str(t.get("text") or "").strip() for t in (v.get("tag_list") or []) if isinstance(t, dict) and t.get("text")]
                ratio = " · ".join(tags) if tags else str(v.get("price_desc") or v.get("price_text") or "")
                win = str(extra.get("total_window_size") or v.get("total_window_size") or "256000")
                mem = str(extra.get("memory_profile") or v.get("memory_profile") or ("300k_230" if win == "300000" else "256k"))
                item_id = str(v.get("item_id") or v.get("id") or "10001")
                display = str(v["name"]).strip()
                mid = _slugify(key, display)
                entry = {
                    "id": mid,
                    "key": key,
                    "display": display,
                    "item_id": item_id,
                    "memory_profile": mem,
                    "total_window_size": win,
                    "ratio": ratio,
                    "reasoning_levels": levels,
                    "default_effort": default_effort,
                }
                if key not in seen_keys:
                    order.append(key)
                seen_keys[key] = entry
            for c in v.values():
                if isinstance(c, (dict, list)):
                    walk(c, depth + 1)

    walk(data.get("menuConfV2") or data)
    return [seen_keys[k] for k in order]


def sync_upstream_models() -> dict:
    cookie = _pick_cookie()
    html = _fetch_chat_html(cookie)
    models = _parse_office_models(html)
    if not models:
        raise RuntimeError("上游未返回任何豆包工作模型，保留原有配置")

    def _mutate(cfg: dict) -> tuple[list[str], list[str]]:
        old_models = list(cfg.get("models") or [])
        new_models: list[str] = []
        aliases = dict(cfg.get("model_aliases") or {})
        params = dict(cfg.get("model_params") or {})

        for m in models:
            mid = m["id"]
            if mid not in new_models:
                new_models.append(mid)
            aliases[mid] = m["key"]
            # Also allow calling by raw upstream key or display-like aliases
            aliases[m["key"]] = m["key"]
            prev_p = dict(params.get(mid) or {})
            prev_p.update({
                "display": m["display"],
                "item_id": m["item_id"],
                "memory_profile": m["memory_profile"],
                "total_window_size": m["total_window_size"],
                "ratio": m["ratio"],
                "reasoning_levels": m["reasoning_levels"],
                "default_effort": m["default_effort"],
            })
            params[mid] = prev_p

        cfg["models"] = new_models
        cfg["model_aliases"] = aliases
        cfg["model_params"] = params
        return old_models, new_models

    old_models, new_models = core.update_config_json(_mutate)

    reload_res = core.gw_json("POST", "/admin/reload-models")
    if isinstance(reload_res, dict) and reload_res.get("error"):
        err = reload_res["error"]
        msg = err.get("message") if isinstance(err, dict) else str(err)
        raise RuntimeError(f"模型已写入配置，但网关热重载失败：{msg}")
    added = [x for x in new_models if x not in old_models]
    return {
        "ok": True,
        "total": len(new_models),
        "added": added,
        "models": new_models,
        "reload": reload_res,
    }
