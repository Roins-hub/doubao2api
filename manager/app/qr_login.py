"""Doubao Work Desktop Passport QR login (aid=582478, IPv4 keep-alive, CSRF, 302 cookies)."""
from __future__ import annotations

import base64
import http.client
import json
import re
import secrets
import socket
import ssl
import threading
import time
import urllib.parse
from dataclasses import dataclass, field

from . import proxy_util

PASSPORT = "https://accounts.doubao.com/passport/web/"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36 SamanthaDoubao/2.32.6"
)
# Must match Doubao Work desktop aid=582478 used by doubao2api gateway;
# aid=497858 (web) produces sessions rejected with 710012001 on desktop endpoints.
QR_PARAMS = {
    "aid": "582478",
    "language": "zh",
    "next": "https://www.doubao.com/",
    "is_from_ttaccountsdk": "1",
    "passport_jssdk_version": "4.4.6",
    "passport_jssdk_type": "normal",
    "sdk_version": "2.2.11-doubao.0",
    "pkg_type": "release_version",
    "version_code": "20800",
    "device_platform": "desktop",
}

PROTECTED_COOKIES = {
    "sessionid",
    "sessionid_ss",
    "sid_tt",
    "sid_guard",
    "uid_tt",
    "uid_tt_ss",
    "passport_csrf_token",
    "passport_csrf_token_default",
}


class _IPv4HTTPSConnection(http.client.HTTPSConnection):
    """Force IPv4 to avoid dead IPv6 connect delays inside Docker."""
    def connect(self):
        infos = socket.getaddrinfo(self.host, self.port, socket.AF_INET, socket.SOCK_STREAM)
        if not infos:
            return super().connect()
        af, socktype, proto, _, sa = infos[0]
        sock = socket.socket(af, socktype, proto)
        sock.settimeout(self.timeout)
        sock.connect(sa)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


def _trusted_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlsplit(url)
        host = (parsed.hostname or "").lower()
        return (
            parsed.scheme == "https"
            and (host == "doubao.com" or host.endswith(".doubao.com"))
            and parsed.port in (None, 443)
            and not parsed.username
            and not parsed.password
        )
    except ValueError:
        return False


def _map_status(value) -> str:
    word = str(value or "").strip().lower()
    mapping = {
        "waiting": ("new", "0", "1", "waiting"),
        "scanned": ("scanning", "scanned", "2", "5"),
        "confirmed": ("confirmed", "success", "3", "6"),
        "expired": ("expired", "4", "7"),
        "canceled": ("canceled", "cancelled", "8"),
    }
    for st, words in mapping.items():
        if word in words:
            return st
    return "waiting"


def _extract_png_data_uri(data: dict) -> str:
    raw = data.get("base64_image") or data.get("qrcode") or ""
    if isinstance(raw, str) and raw:
        encoded = raw.removeprefix("data:image/png;base64,").strip()
        try:
            binary = base64.b64decode(encoded, validate=True)
            if len(binary) <= 512000 and binary.startswith(b"\x89PNG\r\n\x1a\n"):
                return "data:image/png;base64," + encoded
        except (ValueError, TypeError):
            pass
    raise RuntimeError("官方未返回可显示的 PNG 二维码")


def _extract_web_context(html: str) -> tuple[str, str]:
    match = re.search(r"window\s*\.\s*_ROUTER_DATA\s*=\s*(\{.*?\})\s*;?\s*</script>", html, re.S)
    if match:
        try:
            data = json.loads(match.group(1))["loaderData"]["chat_layout"]["chat_layout"]
            web_id = str(data["launchCore"]["web_id"])
            if web_id.isdigit():
                return web_id, web_id
        except Exception:
            pass
    m2 = re.search(r'"web_id"\s*:\s*"?(\d{10,})"?', html)
    if m2:
        wid = m2.group(1)
        return wid, wid
    return "", ""


@dataclass
class QRSession:
    session_id: str
    cookies: dict[str, str] = field(default_factory=dict)
    conns: dict[str, _IPv4HTTPSConnection] = field(default_factory=dict)
    expires_at: float = 0.0
    custom_name: str = ""
    custom_note: str = ""
    proxy_url: str = ""
    token: str = ""
    image: str = ""
    status: str = "waiting"
    raw_status: str = ""
    account_name: str = ""
    nickname: str = ""
    device_id: str = ""
    error: str = ""
    last_poll: float = 0.0
    busy_count: int = 0
    canceled_event: threading.Event = field(default_factory=threading.Event)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def close(self) -> None:
        for conn in list(self.conns.values()):
            try:
                conn.close()
            except Exception:
                pass
        self.conns.clear()

    def public(self, include_image: bool = False) -> dict:
        out = {
            "ok": True,
            "id": self.session_id,
            "status": self.status,
            "raw_status": self.raw_status,
            "expires_at": self.expires_at,
            "account_name": self.account_name,
            "nickname": self.nickname,
            "device_id": self.device_id,
            "error": self.error,
        }
        if include_image:
            out["image"] = self.image
        return out


class QRLoginManager:
    def __init__(self) -> None:
        self._sessions: dict[str, QRSession] = {}
        self._guard = threading.Lock()
        self._ssl_ctx = ssl.create_default_context()

    def _cleanup(self) -> None:
        now = time.time()
        dead = [
            sid for sid, s in self._sessions.items()
            if s.expires_at + 120 < now or (s.status in ("confirmed", "expired", "canceled") and s.expires_at < now)
        ]
        for sid in dead:
            s = self._sessions.pop(sid, None)
            if s:
                s.close()

    def _get(
        self,
        sess: QRSession,
        url: str,
        params: dict | None = None,
        accept: str = "application/json, text/plain, */*",
    ) -> tuple[int, bytes, str]:
        if params:
            sep = "&" if "?" in url else "?"
            url = url + sep + urllib.parse.urlencode(params)
        if not _trusted_url(url):
            raise RuntimeError(f"非法跳转域名，已拦截: {url[:80]}")
        parsed = urllib.parse.urlsplit(url)
        host = parsed.hostname or ""
        path = (parsed.path or "/") + (("?" + parsed.query) if parsed.query else "")
        headers = {
            "Host": host,
            "User-Agent": USER_AGENT,
            "Referer": "https://www.doubao.com/",
            "Accept": accept,
            "Accept-Encoding": "identity",
            "Connection": "keep-alive",
        }
        if sess.cookies:
            headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in sess.cookies.items())
        csrf = sess.cookies.get("passport_csrf_token") or sess.cookies.get("passport_csrf_token_default") or ""
        if csrf:
            headers["X-Tt-Passport-Csrf-Token"] = csrf

        last_err = None
        for _ in range(2):
            conn = sess.conns.get(host)
            if conn is None:
                eff_proxy = sess.proxy_url or proxy_util.get_global_proxy()
                conn = proxy_util.ProxiedIPv4HTTPSConnection(host, 443, timeout=15, context=self._ssl_ctx, proxy_url=eff_proxy)
                sess.conns[host] = conn
            try:
                conn.request("GET", path, headers=headers)
                resp = conn.getresponse()
                body = resp.read(4 * 1024 * 1024)
                status = resp.status
                for sc in resp.headers.get_all("Set-Cookie") or []:
                    pair = sc.split(";", 1)[0].strip()
                    if "=" in pair:
                        k, v = pair.split("=", 1)
                        k = k.strip()
                        v = v.strip()
                        if k:
                            if v:
                                sess.cookies[k] = v
                            elif k not in PROTECTED_COOKIES:
                                sess.cookies.pop(k, None)
                loc = ""
                if 300 <= status < 400:
                    raw_loc = resp.headers.get("Location") or ""
                    if raw_loc:
                        loc = urllib.parse.urljoin(url, raw_loc)
                return status, body, loc
            except Exception as exc:
                last_err = exc
                try:
                    conn.close()
                except Exception:
                    pass
                sess.conns.pop(host, None)
        raise RuntimeError(f"连接豆包官方接口失败: {last_err}")

    def _get_follow(self, sess: QRSession, url: str, accept: str = "text/html,application/xhtml+xml,*/*;q=0.8") -> tuple[int, bytes]:
        cur = url
        status, body = 0, b""
        for _ in range(8):
            status, body, loc = self._get(sess, cur, accept=accept)
            if not loc:
                break
            cur = loc
        return status, body

    def _get_json(self, sess: QRSession, url: str, params: dict | None = None) -> dict:
        status, body, _ = self._get(sess, url, params)
        if not (200 <= status < 300):
            raise RuntimeError(f"豆包官方接口返回 HTTP {status}")
        try:
            obj = json.loads(body.decode("utf-8", "replace"))
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
        raise RuntimeError("豆包官方返回非 JSON 数据")

    def start(self, name: str = "", note: str = "", proxy: str = "") -> dict:
        with self._guard:
            self._cleanup()
            sid = secrets.token_urlsafe(18)
            sess = QRSession(
                session_id=sid,
                expires_at=time.time() + 180,
                custom_name=name.strip(),
                custom_note=note.strip(),
                proxy_url=proxy_util.validate_proxy_url(proxy),
            )
            self._sessions[sid] = sess
        try:
            try:
                self._get(sess, "https://www.doubao.com/", accept="text/html,application/xhtml+xml,*/*;q=0.8")
            except Exception:
                pass
            resp = self._get_json(sess, PASSPORT + "get_qrcode/", QR_PARAMS)
            data = resp.get("data") or {}
            if not isinstance(data, dict) or str(data.get("error_code", "0")) != "0" or not data.get("token"):
                msg = data.get("description") or resp.get("message") or "官方拒绝生成二维码"
                raise RuntimeError(str(msg))
            sess.token = str(data["token"])
            sess.image = _extract_png_data_uri(data)
            return sess.public(include_image=True)
        except Exception:
            with self._guard:
                s_rm = self._sessions.pop(sid, None)
                if s_rm:
                    s_rm.close()
            raise

    def poll(self, session_id: str, on_confirmed) -> dict:
        with self._guard:
            sess = self._sessions.get(session_id)
        if not sess:
            raise KeyError("登录会话不存在或已过期")
        with sess.lock:
            if sess.canceled_event.is_set() or sess.status in ("confirmed", "expired", "canceled"):
                if sess.canceled_event.is_set():
                    sess.status = "canceled"
                return sess.public()
            if sess.expires_at <= time.time():
                sess.status = "expired"
                sess.token = sess.image = ""
                sess.close()
                return sess.public()
            if time.monotonic() - sess.last_poll < 2.2:
                return sess.public()
            sess.last_poll = time.monotonic()
            resp = self._get_json(sess, PASSPORT + "check_qrconnect/", {**QR_PARAMS, "token": sess.token})
            data = resp.get("data") or {}
            if not isinstance(data, dict):
                raise RuntimeError("官方扫码状态返回异常")
            err_code = str(data.get("error_code", "0"))
            if err_code == "2156":
                sess.busy_count += 1
                if sess.busy_count <= 2:
                    # Transient Passport rate-limit: back off 5s without killing the QR session
                    sess.last_poll = time.monotonic() + 3.0
                    return sess.public()
                raise RuntimeError("豆包风控限流（2156）：同一 IP 短时间请求过频，请等 15~30 秒后点「刷新二维码」重试")
            if err_code != "0":
                desc = data.get("description") or resp.get("message") or f"error_code={err_code}"
                raise RuntimeError(f"豆包状态查询失败（{err_code}）：{desc}")
            sess.busy_count = 0
            raw_st = str(data.get("status") or "")
            sess.raw_status = raw_st
            st = _map_status(raw_st)
            if st == "confirmed":
                redirect = data.get("redirect_url") or ""
                if redirect:
                    redirect = urllib.parse.urljoin(PASSPORT, redirect)
                    self._get_follow(sess, redirect, accept="text/html,application/xhtml+xml,*/*;q=0.8")
                uid, nickname, matched_aid = "", "", "582478"
                for cand_aid in ("582478", "497858"):
                    try:
                        info = self._get_json(
                            sess,
                            "https://www.doubao.com/passport/account/info/v2/",
                            {"aid": cand_aid, "real_aid": cand_aid, "account_sdk_source": "web", "sdk_version": "2.2.5"},
                        )
                        user = info.get("data") or {}
                        u_id = str(user.get("user_id_str") or user.get("user_id") or "") if isinstance(user, dict) else ""
                        if u_id.isdigit() and int(u_id) > 0:
                            uid = u_id
                            nickname = str(user.get("name") or user.get("screen_name") or "").strip()
                            matched_aid = cand_aid
                            break
                    except Exception:
                        pass
                if not uid:
                    raise RuntimeError("扫码已确认，但未通过豆包身份校验，请刷新二维码重试")
                device_id, web_id = "", ""
                try:
                    _, html_bytes = self._get_follow(sess, "https://www.doubao.com/chat/")
                    device_id, web_id = _extract_web_context(html_bytes.decode("utf-8", "replace"))
                except Exception as exc:
                    print(f"[qr_login] extract_web_context warn: {exc}", flush=True)
                if not (sess.cookies.get("sessionid") or sess.cookies.get("sessionid_ss")):
                    raise RuntimeError(f"扫码已确认，但未获取到 sessionid Cookie（当前键：{list(sess.cookies.keys())}），请重试")
                cookie_str = "; ".join(f"{k}={v}" for k, v in sess.cookies.items())
                acct_name = sess.custom_name or (f"db-{uid[-6:]}" if len(uid) >= 6 else f"db-{secrets.token_hex(3)}")
                prof = "桌面版" if matched_aid == "582478" else "网页版"
                acct_note = sess.custom_note or (f"扫码({prof}) · {nickname}" if nickname else f"扫码({prof})")
                if sess.canceled_event.is_set():
                    sess.status = "canceled"
                    sess.token = sess.image = ""
                    sess.close()
                    return sess.public()
                on_confirmed(acct_name, cookie_str, device_id, web_id, acct_note, matched_aid, sess.proxy_url)
                sess.account_name = acct_name
                sess.nickname = nickname
                sess.device_id = device_id
                sess.token = ""
                sess.image = ""
                sess.close()
            elif st in ("expired", "canceled"):
                sess.token = ""
                sess.image = ""
                sess.close()
            sess.status = st
            return sess.public()

    def cancel(self, session_id: str) -> dict:
        with self._guard:
            sess = self._sessions.pop(session_id, None)
        if sess:
            sess.canceled_event.set()
            with sess.lock:
                sess.status = "canceled"
                sess.token = sess.image = ""
                sess.close()
        return {"ok": True}


QR_MANAGER = QRLoginManager()


def probe_cookie_account(cookie_str: str, proxy: str = "") -> dict:
    """Verify a raw Cookie header or Cookie-Editor JSON array against Doubao (582478 desktop -> 497858 web)."""
    raw = cookie_str.strip()
    cookies: dict[str, str] = {}
    if raw.startswith("[") or raw.startswith("{"):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict) and isinstance(parsed.get("cookies"), list):
                parsed = parsed["cookies"]
            if isinstance(parsed, list):
                for item in parsed:
                    if isinstance(item, dict) and item.get("name"):
                        k = str(item["name"]).strip()
                        v = str(item.get("value", "")).strip()
                        if k:
                            cookies[k] = v
            elif isinstance(parsed, dict):
                for k, v in parsed.items():
                    if k and isinstance(v, (str, int, float)):
                        cookies[str(k).strip()] = str(v).strip()
        except Exception:
            pass
    if cookies:
        clean = "; ".join(f"{k}={v}" for k, v in cookies.items())
    else:
        clean = re.sub(r"^\s*cookie\s*:\s*", "", raw, flags=re.I)
        clean = " ".join(clean.replace("\r", " ").replace("\n", " ").split())
        for part in clean.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                k, v = k.strip(), v.strip()
                if k:
                    cookies[k] = v
    sess = QRSession(session_id="probe", cookies=cookies, proxy_url=proxy_util.validate_proxy_url(proxy), expires_at=time.time() + 30)
    mgr = QRLoginManager()
    uid, nickname, matched_aid = "", "", ""
    device_id, web_id = "", ""
    try:
        for cand_aid in ("582478", "497858"):
            try:
                info = mgr._get_json(
                    sess,
                    "https://www.doubao.com/passport/account/info/v2/",
                    {"aid": cand_aid, "real_aid": cand_aid, "account_sdk_source": "web", "sdk_version": "2.2.5"},
                )
                user = info.get("data") or {}
                u_id = str(user.get("user_id_str") or user.get("user_id") or "") if isinstance(user, dict) else ""
                if u_id.isdigit() and int(u_id) > 0:
                    uid = u_id
                    nickname = str(user.get("name") or user.get("screen_name") or "").strip()
                    matched_aid = cand_aid
                    break
            except Exception:
                pass
        try:
            _, html_bytes = mgr._get_follow(sess, "https://www.doubao.com/chat/")
            device_id, web_id = _extract_web_context(html_bytes.decode("utf-8", "replace"))
        except Exception:
            pass
    finally:
        sess.close()
    # If probe didn't match either aid, default web if s_v_web_id exists else 497858
    if not matched_aid:
        matched_aid = "497858"
    return {
        "cookie": clean,
        "valid": bool(uid),
        "uid": uid,
        "nickname": nickname,
        "local_app_id": matched_aid,
        "profile": "desktop" if matched_aid == "582478" else "web",
        "device_id": device_id,
        "web_id": web_id,
    }
