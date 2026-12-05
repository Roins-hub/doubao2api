"""Pure-stdlib HTTP/HTTPS/SOCKS5 proxy dialer, config persistence, and exit-IP tester."""
from __future__ import annotations

import base64
import http.client
import json
import os
import socket
import ssl
import struct
import time
import urllib.parse
from pathlib import Path

from . import core

ALLOWED_SCHEMES = {"http", "https", "socks5", "socks5h"}


def validate_proxy_url(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    parsed = urllib.parse.urlsplit(s)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ALLOWED_SCHEMES:
        raise ValueError(f"不支持的代理协议：{scheme or '空'}（仅支持 http://、https://、socks5://、socks5h://）")
    if not parsed.hostname or not parsed.port:
        raise ValueError("代理地址格式错误，需包含主机和端口，如 socks5://user:pass@1.2.3.4:1080")
    return s


def mask_proxy(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    try:
        p = urllib.parse.urlsplit(s)
        hostport = f"{p.hostname}:{p.port}" if p.port else (p.hostname or "")
        if p.username or p.password:
            return f"{p.scheme}://***@{hostport}"
        return f"{p.scheme}://{hostport}"
    except Exception:
        return s


def _cfg_path() -> Path:
    return Path(os.environ.get("DOUBAO2API_CONFIG", "/data/config.json"))


def get_global_proxy() -> str:
    try:
        cfg = json.loads(_cfg_path().read_text(encoding="utf-8"))
        return str(((cfg.get("upstream") or {}).get("proxy")) or "").strip()
    except Exception:
        return ""


def set_global_proxy(raw_proxy: str) -> dict:
    proxy = validate_proxy_url(raw_proxy)
    p = _cfg_path()
    cfg = json.loads(p.read_text(encoding="utf-8"))
    up = dict(cfg.get("upstream") or {})
    up["proxy"] = proxy
    cfg["upstream"] = up
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, p)
    gw_res = core.gw_json("POST", "/admin/proxy", {"proxy": proxy})
    return {"ok": True, "proxy": proxy, "masked": mask_proxy(proxy), "gateway": gw_res}


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("代理连接意外断开")
        buf.extend(chunk)
    return bytes(buf)


def _connect_ipv4(host: str, port: int, timeout: float) -> socket.socket:
    infos = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM)
    if not infos:
        infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    last_err = None
    for af, socktype, proto, _, sa in infos:
        sock = socket.socket(af, socktype, proto)
        sock.settimeout(timeout)
        try:
            sock.connect(sa)
            return sock
        except Exception as exc:
            last_err = exc
            try:
                sock.close()
            except Exception:
                pass
    raise last_err or ConnectionError(f"无法连接到 {host}:{port}")


def connect_via_proxy(target_host: str, target_port: int, proxy_url: str = "", timeout: float = 15.0) -> socket.socket:
    proxy = (proxy_url or "").strip()
    if not proxy:
        return _connect_ipv4(target_host, target_port, timeout)

    parsed = urllib.parse.urlsplit(proxy)
    scheme = (parsed.scheme or "").lower()
    phost = parsed.hostname or ""
    pport = parsed.port or (1080 if scheme.startswith("socks5") else 8080)
    user = urllib.parse.unquote(parsed.username) if parsed.username is not None else ""
    pwd = urllib.parse.unquote(parsed.password) if parsed.password is not None else ""
    has_auth = parsed.username is not None

    sock = _connect_ipv4(phost, pport, timeout)
    try:
        if scheme in ("http", "https"):
            if scheme == "https":
                ctx = ssl.create_default_context()
                sock = ctx.wrap_socket(sock, server_hostname=phost)
            req = f"CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\n"
            if has_auth:
                token = base64.b64encode(f"{user}:{pwd}".encode("utf-8")).decode("ascii")
                req += f"Proxy-Authorization: Basic {token}\r\n"
            req += "Proxy-Connection: keep-alive\r\n\r\n"
            sock.sendall(req.encode("ascii"))
            resp_buf = bytearray()
            while b"\r\n\r\n" not in resp_buf:
                chunk = sock.recv(4096)
                if not chunk:
                    raise ConnectionError("HTTP 代理握手提前断开")
                resp_buf.extend(chunk)
                if len(resp_buf) > 32768:
                    raise RuntimeError("HTTP 代理响应头过长")
            status_line = resp_buf.split(b"\r\n", 1)[0].decode("latin1", "replace")
            parts = status_line.split(" ", 2)
            if len(parts) < 2 or parts[1] != "200":
                raise RuntimeError(f"HTTP 代理 CONNECT 被拒绝：{status_line}")
            return sock

        if scheme in ("socks5", "socks5h"):
            # RFC 1928 greeting
            if has_auth:
                sock.sendall(b"\x05\x02\x00\x02")
            else:
                sock.sendall(b"\x05\x01\x00")
            ver, method = _recv_exact(sock, 2)
            if ver != 5:
                raise RuntimeError(f"SOCKS5 代理版本异常：{ver}")
            if method == 2:
                if not has_auth:
                    raise RuntimeError("SOCKS5 代理需要用户名和密码")
                ub, pb = user.encode("utf-8"), pwd.encode("utf-8")
                sock.sendall(b"\x01" + bytes([len(ub)]) + ub + bytes([len(pb)]) + pb)
                _, st = _recv_exact(sock, 2)
                if st != 0:
                    raise RuntimeError("SOCKS5 代理账号密码认证失败")
            elif method != 0:
                raise RuntimeError(f"SOCKS5 代理拒绝认证方式：{method}")

            # RFC 1928 CONNECT (ATYP=0x03 domain name resolved remotely on proxy)
            hb = target_host.encode("idna")
            req = b"\x05\x01\x00\x03" + bytes([len(hb)]) + hb + struct.pack("!H", int(target_port))
            sock.sendall(req)
            rep = _recv_exact(sock, 4)
            if rep[0] != 5 or rep[1] != 0:
                raise RuntimeError(f"SOCKS5 CONNECT 失败（错误码 {rep[1]}）")
            atyp = rep[3]
            if atyp == 1:
                _recv_exact(sock, 4 + 2)
            elif atyp == 3:
                alen = _recv_exact(sock, 1)[0]
                _recv_exact(sock, alen + 2)
            elif atyp == 4:
                _recv_exact(sock, 16 + 2)
            else:
                raise RuntimeError(f"SOCKS5 响应地址类型异常：{atyp}")
            return sock

        raise ValueError(f"不支持的代理协议：{scheme}")
    except Exception:
        try:
            sock.close()
        except Exception:
            pass
        raise


class ProxiedIPv4HTTPSConnection(http.client.HTTPSConnection):
    """HTTPSConnection with IPv4 direct or HTTP/HTTPS/SOCKS5 proxy tunneling."""

    def __init__(self, host, port=443, timeout=15, context=None, proxy_url: str = ""):
        super().__init__(host, port=port, timeout=timeout, context=context)
        self._proxy_url = (proxy_url or "").strip()

    def connect(self):
        sock = connect_via_proxy(self.host, self.port, self._proxy_url, timeout=self.timeout or 15)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


def test_proxy(raw_proxy: str = "") -> dict:
    proxy = validate_proxy_url(raw_proxy)
    ctx = ssl.create_default_context()
    t0 = time.monotonic()
    exit_ip = ""
    location = ""
    # 1. Query exit IP + geo location (China-friendly myip.ipip.net first, fallback ipify)
    for host, path in (("myip.ipip.net", "/json"), ("api.ipify.org", "/?format=json")):
        conn = ProxiedIPv4HTTPSConnection(host, 443, timeout=12, context=ctx, proxy_url=proxy)
        try:
            conn.request("GET", path, headers={"Host": host, "User-Agent": "curl/8.5", "Accept": "application/json"})
            resp = conn.getresponse()
            body = resp.read(65536).decode("utf-8", "replace")
            if resp.status == 200:
                d = json.loads(body)
                if isinstance(d.get("data"), dict) and d["data"].get("ip"):
                    exit_ip = str(d["data"]["ip"])
                    loc_list = [str(x) for x in (d["data"].get("location") or []) if x]
                    location = " ".join(loc_list)
                    break
                if d.get("ip"):
                    exit_ip = str(d["ip"])
                    break
        except Exception:
            continue
        finally:
            conn.close()

    # 2. Verify Doubao Passport reachability through this proxy
    doubao_ok = False
    doubao_msg = ""
    conn2 = ProxiedIPv4HTTPSConnection("accounts.doubao.com", 443, timeout=12, context=ctx, proxy_url=proxy)
    try:
        conn2.request(
            "GET",
            "/passport/web/get_qrcode/?aid=582478&language=zh&next=https%3A%2F%2Fwww.doubao.com%2F&is_from_ttaccountsdk=1&passport_jssdk_version=4.4.6&passport_jssdk_type=normal&sdk_version=2.2.11-doubao.0&pkg_type=release_version&version_code=20800&device_platform=desktop",
            headers={"Host": "accounts.doubao.com", "User-Agent": "Mozilla/5.0", "Referer": "https://www.doubao.com/"},
        )
        r2 = conn2.getresponse()
        b2 = r2.read(262144).decode("utf-8", "replace")
        if r2.status == 200:
            j2 = json.loads(b2)
            ec = str((j2.get("data") or {}).get("error_code", ""))
            doubao_ok = ec == "0"
            doubao_msg = "豆包 Passport 可达" if doubao_ok else f"error_code={ec}"
        else:
            doubao_msg = f"HTTP {r2.status}"
    except Exception as exc:
        doubao_msg = str(exc)
    finally:
        conn2.close()

    latency_ms = int((time.monotonic() - t0) * 1000)
    if not exit_ip and not doubao_ok:
        raise RuntimeError(f"代理连通性测试失败：{doubao_msg or '无法获取出口 IP'}")
    return {
        "ok": True,
        "mode": "代理" if proxy else "服务器直连",
        "proxy_masked": mask_proxy(proxy),
        "ip": exit_ip or "未知",
        "location": location,
        "doubao_ok": doubao_ok,
        "doubao_msg": doubao_msg,
        "latency_ms": latency_ms,
    }
