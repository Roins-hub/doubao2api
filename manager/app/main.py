"""doubao-manager：豆包号池管理面板（FastAPI 版）。

架构对齐 workbuddy 面板：
  main.py        ← 应用装配（等价 server/main.py）
  core.py        ← 数据库 / 网关客户端 / 同步逻辑（等价 services/）
  web/index.html ← 前端静态页（等价 web/out）
"""
import base64
import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.parse

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel

from . import core, qr_login, model_sync, proxy_util

app = FastAPI(title="doubao-manager", version="1.0")
PANEL_AUTH = os.environ.get("PANEL_AUTH", "")  # "user:pass"，空=不鉴权


SESSION_COOKIE = "ds_panel_sess"
_RAW_SECRET = (os.environ.get("PANEL_SECRET") or PANEL_AUTH or "doubao-panel").encode()
SESSION_SECRET = hashlib.sha256(b"doubao-panel-sess-v1:" + _RAW_SECRET).digest()


def _sign(val: str) -> str:
    """对 "exp|user" 做 HMAC 签名，返回 cookie 值。"""
    msg = val.encode()
    mac = hmac.new(SESSION_SECRET, msg, hashlib.sha256).hexdigest()[:32]
    return base64.urlsafe_b64encode(msg).decode() + "." + mac


def _verify(raw: str) -> str | None:
    """校验 cookie，返回用户名；失败返回 None。"""
    try:
        b64, mac = raw.split(".", 1)
        msg = base64.urlsafe_b64decode(b64.encode()).decode()
        want = hmac.new(SESSION_SECRET, msg.encode(), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(mac, want):
            return None
        exp_s, user = msg.split("|", 1)
        if int(exp_s) < int(time.time()):
            return None
        return user
    except Exception:
        return None


def _current_user(request) -> str | None:
    raw = request.cookies.get(SESSION_COOKIE, "")
    return _verify(raw) if raw else None


LOGIN_HTML = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>登录 · 豆包管理器</title>
<script>
(function(){try{var t=localStorage.getItem('doubao_theme');if(!t)t=matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light';document.documentElement.setAttribute('data-theme',t);}catch(e){}})();
</script>
<style>
:root{--bg:#f6f7f9;--card:#ffffff;--border:#e4e7ec;--border2:#d0d5dd;--fg:#101828;--fg2:#667085;--accent:#10b981;--accent-h:#059669;--ring:rgba(16,185,129,.22);--bad:#dc2626;--bad-bg:rgba(220,38,38,.09);--shadow:0 12px 36px rgba(16,24,40,.08)}
[data-theme="dark"]{--bg:#0a0d12;--card:#11161f;--border:#222b38;--border2:#313e52;--fg:#f0f4f8;--fg2:#8b98ac;--accent:#10b981;--accent-h:#34d399;--ring:rgba(16,185,129,.28);--bad:#f87171;--bad-bg:rgba(248,113,113,.14);--shadow:0 16px 48px rgba(0,0,0,.48)}
*{box-sizing:border-box}body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;padding:20px;
background:var(--bg);color:var(--fg);font:14px/1.6 -apple-system,BlinkMacSystemFont,"Inter","PingFang SC","Segoe UI",sans-serif;-webkit-font-smoothing:antialiased}
.theme-btn{position:fixed;top:18px;right:18px;width:36px;height:36px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--fg2);cursor:pointer;display:grid;place-items:center}
.theme-btn:hover{color:var(--fg);border-color:var(--border2)}
.box{width:100%;max-width:368px;background:var(--card);border:1px solid var(--border);border-radius:16px;padding:30px 28px;box-shadow:var(--shadow)}
.head{display:flex;align-items:center;gap:12px;margin-bottom:22px}
.logo{width:38px;height:38px;border-radius:10px;background:linear-gradient(135deg,#10b981,#059669);color:#fff;display:grid;place-items:center;box-shadow:0 4px 12px rgba(16,185,129,.3);flex:none}
h1{margin:0;font-size:17px;font-weight:700;letter-spacing:-.01em}p.sub{margin:2px 0 0;color:var(--fg2);font-size:12.5px}
label{display:block;font-size:12.5px;font-weight:500;color:var(--fg2);margin:14px 0 6px}
.pw-wrap{position:relative}
input{width:100%;background:var(--bg);border:1px solid var(--border2);color:var(--fg);border-radius:9px;padding:10px 12px;font:inherit;transition:border-color .15s,box-shadow .15s}
.pw-wrap input{padding-right:40px}
input:focus{outline:none;border-color:var(--accent);box-shadow:0 0 0 3px var(--ring)}
.pw-eye{position:absolute;right:8px;top:50%;transform:translateY(-50%);border:0;background:transparent;color:var(--fg2);cursor:pointer;padding:4px;font-size:12px}
button.submit{width:100%;margin-top:20px;background:var(--accent);color:#fff;border:0;border-radius:9px;
padding:11px;font-weight:600;font-size:14px;cursor:pointer;transition:background .15s}button.submit:hover{background:var(--accent-h)}
.err{margin-top:14px;font-size:12.5px;color:var(--bad);background:var(--bad-bg);border-radius:8px;padding:8px 11px}
.err:empty{display:none}
</style></head><body>
<button class="theme-btn" type="button" onclick="toggleTheme()" title="切换主题" aria-label="切换主题">◐</button>
<form class="box" method="post" action="/login">
  <div class="head">
    <div class="logo"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2L2 7l10 5 10-5-10-5z"/><path d="M2 17l10 5 10-5"/><path d="M2 12l10 5 10-5"/></svg></div>
    <div><h1>豆包管理器</h1><p class="sub">doubao2api 号池控制台</p></div>
  </div>
  <label>用户名</label><input name="username" autocomplete="username" placeholder="请输入用户名" autofocus required>
  <label>密码</label><div class="pw-wrap"><input id="pw" name="password" type="password" autocomplete="current-password" placeholder="请输入密码" required><button class="pw-eye" type="button" onclick="var i=document.getElementById('pw');i.type=i.type==='password'?'text':'password';this.textContent=i.type==='password'?'显示':'隐藏'">显示</button></div>
  <button class="submit" type="submit">登 录</button>
  <div class="err">__ERR__</div>
</form>
<script>function toggleTheme(){var n=document.documentElement.getAttribute('data-theme')==='dark'?'light':'dark';document.documentElement.setAttribute('data-theme',n);try{localStorage.setItem('doubao_theme',n)}catch(e){}}</script>
</body></html>"""


@app.middleware("http")
async def session_auth(request, call_next):
    path = request.url.path
    # 放行：登录页/登出/健康检查/网关接口
    if not PANEL_AUTH or path in ("/login", "/logout", "/healthz") or path.startswith("/v1/"):
        return await call_next(request)
    if _current_user(request):
        return await call_next(request)
    # 未登录：接口返回 401 JSON，页面跳登录
    if path.startswith("/api/"):
        return JSONResponse({"error": {"code": "unauthorized", "message": "请先登录"}}, status_code=401)
    return RedirectResponse("/login", status_code=302)


@app.get("/login")
def login_page(request: Request):
    if _current_user(request):
        return RedirectResponse("/", status_code=302)
    return HTMLResponse(LOGIN_HTML.replace("__ERR__", ""))


@app.post("/login")
async def login_submit(request: Request):
    raw = (await request.body()).decode("utf-8", "ignore")
    form = dict(urllib.parse.parse_qsl(raw, keep_blank_values=True))
    username = (form.get("username") or "").strip()
    password = form.get("password") or ""
    want_user, sep, want_pass = PANEL_AUTH.partition(":")
    if sep and hmac.compare_digest(username, want_user) and hmac.compare_digest(password, want_pass):
        exp = int(time.time()) + 7 * 24 * 3600
        is_https = request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").lower() == "https"
        resp = RedirectResponse("/", status_code=302)
        resp.set_cookie(SESSION_COOKIE, _sign(f"{exp}|{username}"), max_age=7 * 24 * 3600,
                        httponly=True, samesite="lax", secure=is_https)
        return resp
    return HTMLResponse(LOGIN_HTML.replace("__ERR__", "用户名或密码不正确"), status_code=401)


@app.get("/logout")
def logout():
    resp = RedirectResponse("/login", status_code=302)
    resp.delete_cookie(SESSION_COOKIE)
    return resp


WEB_DIR = os.path.join(os.path.dirname(__file__), "web")


class AccountIn(BaseModel):
    name: str
    cookie: str
    device_id: str = ""
    web_id: str = ""
    note: str = ""
    proxy: str = ""
    priority: int = 10


class TestIn(BaseModel):
    model: str = "doubao"
    message: str = "你好"
    conversation_id: str = "panel-test"
    reasoning_effort: str = ""


# ---------------- 概览 ----------------
@app.get("/api/overview")
def overview():
    st = core.gw_json("GET", "/admin/status")
    conn = core.db()
    try:
        n_acc = conn.execute("SELECT COUNT(*) c FROM accounts WHERE enabled=1").fetchone()["c"]
        today = conn.execute(
            "SELECT COUNT(*) c, COALESCE(AVG(latency_ms),0) a FROM req_logs WHERE date(ts)=date('now','localtime')"
        ).fetchone()
        tokens_today = conn.execute(
            "SELECT COALESCE(SUM(chars),0) c FROM req_logs WHERE date(ts)=date('now','localtime')"
        ).fetchone()["c"]
    finally:
        conn.close()
    quota = core.gw_json("GET", "/admin/quota")
    gw_usage = core.gw_json("GET", "/admin/usage?days=7")
    u_today_req = sum(u.get("today_requests", 0) for u in (gw_usage.get("usage") or []))
    u_today_tok = sum(u.get("today_tokens", 0) for u in (gw_usage.get("usage") or []))
    u_tok = sum(u.get("tokens", 0) for u in (gw_usage.get("usage") or []))
    # 账号数以网关号池为准（含抓包/扫码导入、不在面板库里的号）
    gw_total = 0 if "error" in st else st.get("total", 0)
    return {
        "gateway": st,
        "accounts_enabled": max(n_acc, gw_total),
        "quota": quota,
        "today_chars": tokens_today,
        "today_tokens_est": u_today_tok,
        "usage_today_requests": u_today_req,
        "usage_tokens_7d": u_tok,
        "requests_today": today["c"],
        "avg_latency_ms": int(today["a"] or 0),
    }


# ---------------- 账号 ----------------
@app.get("/api/accounts")
def list_accounts():
    conn = core.db()
    rows = conn.execute(
        "SELECT name,device_id,web_id,note,enabled,created_at,local_app_id,proxy,priority FROM accounts ORDER BY priority ASC, created_at ASC"
    ).fetchall()
    conn.close()
    items = [dict(r) for r in rows]
    known = {i["name"] for i in items}
    # 合并网关里由扫码等方式直接加入、但面板库还没有的账号
    pool = core.gw_json("GET", "/admin/accounts")
    for a in (pool.get("accounts") or []):
        if a.get("name") and a["name"] not in known:
            items.append({
                "name": a["name"], "device_id": a.get("device_id", ""), "web_id": "",
                "note": "扫码加入", "enabled": 0 if a.get("disabled") else 1,
                "created_at": "", "source": "gateway",
            })
    return {"accounts": items}


@app.post("/api/accounts")
def upsert_account(a: AccountIn):
    name = a.name.strip()
    raw_cookie = a.cookie.strip()
    if not name or not raw_cookie:
        raise HTTPException(400, "name/cookie 必填")
    try:
        acct_proxy = proxy_util.validate_proxy_url(a.proxy)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    probed = qr_login.probe_cookie_account(raw_cookie, proxy=acct_proxy)
    cookie = probed["cookie"]
    if not probed["valid"]:
        raise HTTPException(400, "Cookie 校验失败（未通过豆包登录态检查），请确认已复制完整 Cookie（需含 sessionid）且未退出登录")
    dev_id = a.device_id.strip() or probed["device_id"]
    web_id = a.web_id.strip() or probed["web_id"] or dev_id
    local_app_id = probed["local_app_id"]
    prof_cn = "桌面版" if local_app_id == "582478" else "网页版"
    note = a.note.strip() or (f"{prof_cn} · {probed['nickname']}" if probed["nickname"] else prof_cn)
    conn = core.db()
    try:
        conn.execute(
            "INSERT INTO accounts(name,cookie,device_id,web_id,note,local_app_id,proxy,priority,enabled) VALUES(?,?,?,?,?,?,?,?,1) "
            "ON CONFLICT(name) DO UPDATE SET cookie=excluded.cookie,device_id=excluded.device_id,"
            "web_id=excluded.web_id,note=excluded.note,local_app_id=excluded.local_app_id,proxy=excluded.proxy,priority=excluded.priority,enabled=1",
            (name, cookie, dev_id, web_id, note, local_app_id, acct_proxy, max(1, min(999, int(a.priority or 10)))),
        )
        conn.commit()
    finally:
        conn.close()
    reload_res = core.sync_accounts()
    core.gw_json("POST", "/admin/cookie", {"name": name, "cookie": cookie})
    return {
        "ok": True,
        "valid": True,
        "profile": probed["profile"],
        "local_app_id": local_app_id,
        "nickname": probed["nickname"],
        "device_id": dev_id,
        "reload": reload_res,
    }


@app.delete("/api/accounts/{name}")
def delete_account(name: str):
    conn = core.db()
    try:
        conn.execute("DELETE FROM accounts WHERE name=?", (name,))
        conn.commit()
    finally:
        conn.close()
    core.gw_json("DELETE", "/admin/accounts?name=" + urllib.parse.quote(name, safe=""))
    return {"ok": True, "reload": core.sync_accounts()}


@app.post("/api/accounts/{name}/toggle")
def toggle_account(name: str):
    conn = core.db()
    try:
        row = conn.execute("SELECT enabled FROM accounts WHERE name=?", (name,)).fetchone()
        if not row:
            raise HTTPException(404, "账号不存在")
        new = 0 if row["enabled"] else 1
        conn.execute("UPDATE accounts SET enabled=? WHERE name=?", (new, name))
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "enabled": new, "reload": core.sync_accounts()}




class QRStartIn(BaseModel):
    name: str = ""
    note: str = ""
    proxy: str = ""


def _save_qr_account(name: str, cookie: str, device_id: str, web_id: str, note: str, local_app_id: str = "582478", proxy: str = "") -> None:
    conn = core.db()
    try:
        conn.execute(
            "INSERT INTO accounts(name,cookie,device_id,web_id,note,local_app_id,proxy,enabled)"
            " VALUES(?,?,?,?,?,?,?,1)"
            " ON CONFLICT(name) DO UPDATE SET"
            " cookie=excluded.cookie, device_id=excluded.device_id,"
            " web_id=excluded.web_id, note=excluded.note, local_app_id=excluded.local_app_id, proxy=excluded.proxy, enabled=1",
            (name, cookie, device_id, web_id, note, local_app_id, proxy),
        )
        conn.commit()
    finally:
        conn.close()
    core.sync_accounts()
    core.gw_json("POST", "/admin/cookie", {"name": name, "cookie": cookie})


@app.post("/api/accounts/qr/start")
def qr_start(req: QRStartIn):
    try:
        return qr_login.QR_MANAGER.start(name=req.name, note=req.note, proxy=req.proxy)
    except Exception as exc:
        print(f"[qr_start] {exc}", flush=True)
        raise HTTPException(502, str(exc))


@app.get("/api/accounts/qr/poll/{session_id}")
def qr_poll(session_id: str):
    try:
        return qr_login.QR_MANAGER.poll(session_id, _save_qr_account)
    except KeyError as exc:
        raise HTTPException(404, str(exc))
    except Exception as exc:
        print(f"[qr_poll] {session_id}: {exc}", flush=True)
        raise HTTPException(502, str(exc))


@app.post("/api/accounts/qr/cancel/{session_id}")
def qr_cancel(session_id: str):
    return qr_login.QR_MANAGER.cancel(session_id)

# ---------------- 模型 ----------------
@app.get("/api/models")
def models():
    d = core.gw_json("GET", "/v1/models")
    items = [{"id": m.get("id")} for m in (d.get("data") or [])]
    return {"models": items, "items": items}


# ---------------- 密钥管理 ----------------
class KeyIn(BaseModel):
    name: str = ""


@app.get("/api/keys")
def list_keys():
    return core.gw_json("GET", "/admin/keys")


@app.post("/api/keys")
def create_key(k: KeyIn):
    return core.gw_json("POST", "/admin/keys", {"name": k.name})


@app.delete("/api/keys/{kid}")
def delete_key(kid: str):
    res = core.gw_json("DELETE", "/admin/keys?id=" + urllib.parse.quote(kid, safe=""))
    core.invalidate_service_key()
    return res


@app.get("/api/usage")
def usage(days: int = 7):
    return core.gw_json("GET", f"/admin/usage?days={days}")


# ---------------- 模型管理 ----------------
@app.get("/api/models/admin")
def models_admin():
    return core.gw_json("GET", "/admin/models")

@app.post("/api/models/sync")
def models_sync():
    try:
        return model_sync.sync_upstream_models()
    except Exception as exc:
        raise HTTPException(502, str(exc))


class ModelToggleIn(BaseModel):
    enabled: bool


@app.post("/api/models/{model_id:path}/toggle")
def models_toggle(model_id: str, body: ModelToggleIn):
    mid = (model_id or "").strip()
    if not mid:
        raise HTTPException(400, "缺少模型名")

    def _mutate(cfg: dict) -> str:
        models_list = list(cfg.get("models") or [])
        if mid not in models_list:
            raise HTTPException(404, f"模型不存在: {mid}")
        params = dict(cfg.get("model_params") or {})
        entry = dict(params.get(mid) or {})
        entry["enabled"] = bool(body.enabled)
        params[mid] = entry
        cfg["model_params"] = params
        # 如果停用的是当前默认模型，自动切换默认模型到首个启用的模型
        if not body.enabled and cfg.get("default_model") == mid:
            for cand in models_list:
                cp = params.get(cand) or {}
                if cp.get("enabled", True):
                    cfg["default_model"] = cand
                    break
        return str(cfg.get("default_model") or "")

    try:
        default_model = core.update_config_json(_mutate)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(500, f"读写配置失败: {exc}")

    reload_res = core.gw_json("POST", "/admin/reload-models")
    if isinstance(reload_res, dict) and reload_res.get("error"):
        err = reload_res["error"]
        msg = err.get("message") if isinstance(err, dict) else str(err)
        raise HTTPException(502, f"配置已写入但网关重载模型失败：{msg}")
    return {
        "ok": True,
        "id": mid,
        "enabled": bool(body.enabled),
        "default_model": default_model,
        "reload": reload_res,
    }



class ModelTestIn(BaseModel):
    model: str = ""


@app.post("/api/models/test")
def models_test(t: ModelTestIn):
    started = time.time()
    payload = {"model": t.model, "metadata": {"conversation_id": "model-test-" + t.model},
               "messages": [{"role": "user", "content": "只回一个字：好"}]}
    try:
        resp = core.gw("POST", "/v1/chat/completions", payload, timeout=120)
        data = json.loads(resp.read().decode("utf-8", "ignore"))
        text = ((data.get("choices") or [{}])[0].get("message") or {}).get("content", "")
        # 上游偶发用正常 content 返回错误话术，这里识别成失败
        bad = any(k in (text or "") for k in ("出了点问题", "稍后重试", "系统繁忙"))
        return {"ok": not bad, "reply": text, "latency_ms": int((time.time() - started) * 1000),
                "error": "上游返回错误话术" if bad else ""}
    except urllib.error.HTTPError as e:  # 网关明确拒绝（如 401）
        return {"ok": False, "error": core.gw_error(e), "latency_ms": int((time.time() - started) * 1000)}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": str(e)[:200], "latency_ms": int((time.time() - started) * 1000)}


# ---------------- 每日签到 ----------------
@app.post("/api/checkin")
def run_checkin(name: str = ""):
    q = f"?name={urllib.parse.quote(name, safe='')}" if name else ""
    return core.gw_json("POST", "/admin/checkin" + q)


@app.get("/api/checkin")
def checkin_status():
    return core.gw_json("GET", "/admin/checkin")


# ---------------- 号池 / 日志 / 设置 ----------------
@app.get("/api/pool")
def pool():
    return core.gw_json("GET", "/admin/accounts")


@app.post("/api/pool/{name}/enable")
def enable_pool_account(name: str):
    return core.gw_json("POST", "/admin/accounts/enable?name=" + urllib.parse.quote(name, safe=""))


@app.get("/api/logs")
def logs(limit: int = Query(50, ge=1, le=500)):
    gw_logs = []
    try:
        r = core.gw_json("GET", f"/admin/logs?limit={limit}", timeout=5)
        if isinstance(r, dict) and isinstance(r.get("logs"), list):
            gw_logs = r["logs"]
    except Exception:
        gw_logs = []

    db_logs = []
    conn = core.db()
    try:
        rows = conn.execute(
            "SELECT ts,model,status,latency_ms,chars,conv,account,error FROM req_logs ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        db_logs = [dict(r) for r in rows]
    finally:
        conn.close()

    if not gw_logs:
        return {"logs": db_logs[:limit]}

    # 合并历史 SQLite 日志（按时间/模型/会话去重，优先保留带调度账号的网关日志）
    gw_keys = {(x.get("ts", "")[:16], x.get("model", ""), x.get("conv", "")) for x in gw_logs}
    merged = list(gw_logs)
    for item in db_logs:
        k = (item.get("ts", "")[:16], item.get("model", ""), item.get("conv", ""))
        if k not in gw_keys:
            merged.append(item)
    merged.sort(key=lambda x: x.get("ts", ""), reverse=True)
    return {"logs": merged[:limit]}


@app.get("/api/settings")
def settings():
    return {
        "gw_base": core.GW_BASE,
        "gw_key_set": bool(core.GW_KEY),
        "accounts_file": core.ACCOUNTS_FILE,
        "db_path": core.DB_PATH,
    }


# ---------------- 扫码 ----------------
@app.post("/api/qr")
def legacy_qr_start():
    return core.gw_json("POST", "/admin/accounts/qr")


@app.get("/api/qr/{qid}")
def legacy_qr_poll(qid: str):
    return core.gw_json("GET", "/admin/accounts/qr?id=" + urllib.parse.quote(qid, safe=""))


# ---------------- 聊天测试（SSE 透传 + 落日志）----------------
@app.post("/api/test")
def test_chat(t: TestIn):
    import json
    import time

    payload = {
        "model": t.model,
        "stream": True,
        "metadata": {"conversation_id": t.conversation_id},
        "messages": [{"role": "user", "content": t.message}],
    }
    if t.reasoning_effort:
        payload["reasoning_effort"] = t.reasoning_effort
    started = time.time()
    chars = {"n": 0}

    def gen():
        try:
            resp = core.gw("POST", "/v1/chat/completions", payload, timeout=600)
        except urllib.error.HTTPError as e:  # 网关明确拒绝（401 等）
            msg = core.gw_error(e)
            core.log_request(model=t.model, status=e.code, conv=t.conversation_id, error=msg[:200])
            yield 'data: {"error":{"message":%s,"code":%d}}\n\n' % (
                json.dumps(msg, ensure_ascii=False), e.code)
            return
        except Exception as e:  # noqa: BLE001
            msg = str(e)[:200]
            core.log_request(model=t.model, status=0, conv=t.conversation_id, error=msg)
            yield 'data: {"error":{"message":%s}}\n\n' % json.dumps(msg, ensure_ascii=False)
            return
        try:
            for line in resp:
                s = line.decode("utf-8", "ignore")
                if s.startswith("data: ") and '"content"' in s:
                    try:
                        d = json.loads(s[6:])
                        chars["n"] += len(d["choices"][0]["delta"].get("content") or "")
                    except Exception:  # noqa: BLE001
                        pass
                yield s
        finally:
            try:
                resp.close()
            except Exception:  # noqa: BLE001
                pass
            # 网关已自动记录 /v1/chat/completions 日志（含实际调度账号），此处不再重复写 SQLite

    return StreamingResponse(gen(), media_type="text/event-stream")


# ---------------- 前端 ----------------
@app.get("/")
def index():
    return FileResponse(
        os.path.join(WEB_DIR, "index.html"),
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "Pragma": "no-cache"},
    )


@app.get("/healthz")
def healthz():
    return JSONResponse({"ok": True})


@app.api_route("/v1/{path:path}", methods=["GET", "POST", "OPTIONS"])
def v1_on_panel(path: str):
    """常见误用：把面板端口当网关端口。给出明确指引而不是 401/404。"""
    gw = core.GW_BASE.replace("127.0.0.1", "").rstrip("/")
    return JSONResponse(
        {
            "error": {
                "message": "这里是管理面板端口（8860），模型接口在网关端口 8850",
                "type": "wrong_port",
                "code": "use_gateway_port",
                "panel_port": 8860,
                "gateway_base": "http://<host>:8850/v1",
                "hint": "把 OPENAI_BASE_URL 改成 http://<host>:8850/v1，密钥用面板「密钥」页生成的那把",
            }
        },
        status_code=404,
    )


class ProxyIn(BaseModel):
    proxy: str = ""


@app.get("/api/proxy")
def get_proxy():
    p = proxy_util.get_global_proxy()
    return {"ok": True, "proxy": p, "masked": proxy_util.mask_proxy(p)}


@app.post("/api/proxy")
def set_proxy(req: ProxyIn):
    try:
        return proxy_util.set_global_proxy(req.proxy)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:
        raise HTTPException(502, str(exc))


@app.post("/api/proxy/test")
def test_proxy_endpoint(req: ProxyIn):
    try:
        return proxy_util.test_proxy(req.proxy)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:
        raise HTTPException(502, str(exc))


@app.post("/api/accounts/{name}/proxy")
def update_account_proxy(name: str, req: ProxyIn):
    try:
        p = proxy_util.validate_proxy_url(req.proxy)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    conn = core.db()
    try:
        cur = conn.execute("UPDATE accounts SET proxy=? WHERE name=?", (p, name))
        if cur.rowcount == 0:
            raise HTTPException(404, "账号不存在")
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "proxy": p, "masked": proxy_util.mask_proxy(p), "reload": core.sync_accounts()}


class PriorityIn(BaseModel):
    priority: int = 10


class AccountTestIn(BaseModel):
    model: str = ""
    prompt: str = "你好"


@app.post("/api/accounts/{name}/priority")
def update_account_priority(name: str, req: PriorityIn):
    prio = max(1, min(999, int(req.priority)))
    conn = core.db()
    try:
        cur = conn.execute("UPDATE accounts SET priority=? WHERE name=?", (prio, name))
        if cur.rowcount == 0:
            raise HTTPException(404, "账号不存在")
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "priority": prio, "reload": core.sync_accounts()}


@app.post("/api/accounts/{name}/test")
def test_single_account(name: str, req: AccountTestIn = AccountTestIn()):
    return core.gw_json("POST", "/admin/accounts/test", {"name": name, "model": (req.model or "").strip(), "prompt": (req.prompt or "你好").strip()}, timeout=90)
