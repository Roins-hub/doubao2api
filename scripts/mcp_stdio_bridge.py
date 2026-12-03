#!/usr/bin/env python3
"""MCP stdio 桥：把 stdin/stdout 上的 JSON-RPC 转发给本机 HTTP MCP 端点。

用途：有些 MCP 客户端（如 DSH 的 mcp-client）只支持 stdio 启动方式，
而 doubao2api 的 MCP server 是 HTTP 端点。用这个脚本做一层适配。

用法（客户端里配置）：
    command: python
    args:    ["D:\\Project\\workbuddy\\doubao2api\\localtest\\mcp_stdio_bridge.py"]
    可选环境变量：MCP_HTTP_URL（默认 http://127.0.0.1:8850/mcp）、MCP_HTTP_TOKEN
"""
import json
import os
import sys
import urllib.error
import urllib.request

URL = os.environ.get("MCP_HTTP_URL", "http://127.0.0.1:8850/mcp")
TOKEN = os.environ.get("MCP_HTTP_TOKEN", "").strip()


def forward(req: dict) -> dict | None:
    body = json.dumps(req, ensure_ascii=False).encode()
    headers = {"Content-Type": "application/json"}
    if TOKEN:
        headers["Authorization"] = f"Bearer {TOKEN}"
    r = urllib.request.Request(URL, data=body, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=300) as resp:
            raw = resp.read().decode("utf-8", "ignore").strip()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode("utf-8", "ignore"))
        except Exception:
            return {"jsonrpc": "2.0", "id": req.get("id"), "error": {"code": -32000, "message": f"HTTP {e.code}"}}
    except Exception as e:
        return {"jsonrpc": "2.0", "id": req.get("id"), "error": {"code": -32000, "message": f"{type(e).__name__}: {e}"}}


def write(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            continue
        is_notification = "id" not in req
        resp = forward(req)
        if is_notification:
            # 通知类消息没有响应
            continue
        if resp is None:
            write({"jsonrpc": "2.0", "id": req.get("id"), "error": {"code": -32603, "message": "empty response from bridge"}})
        else:
            write(resp)


if __name__ == "__main__":
    main()
