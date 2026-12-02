package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// MCP server（streamable HTTP / JSON-RPC 2.0）
//
// 豆包支持通过「个人 connector」接入外部 MCP 服务
// （/alice/office/skills/manage/connector/create_personal，mcp_config 支持
// SSE_HTTP / STREAMABLE_HTTP / STDIO 三种传输）。把本服务注册成 connector 之后，
// 模型会直接调用这里声明的工具，工具在本机执行。
//
// 端点：POST /mcp   （单次 JSON-RPC 请求/响应，兼容 streamable HTTP）

type rpcReq struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResp struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcErr         `json:"error,omitempty"`
}

type mcpTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

func mcpTools() []mcpTool {
	obj := func(props map[string]any, required ...string) map[string]any {
		return map[string]any{"type": "object", "properties": props, "required": required}
	}
	str := func(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }
	num := func(desc string) map[string]any { return map[string]any{"type": "integer", "description": desc} }
	return []mcpTool{
		{
			Name:        "Bash",
			Description: "在 workspace 目录下执行 shell 命令，返回 stdout/stderr 与退出码",
			InputSchema: obj(map[string]any{"command": str("要执行的命令")}, "command"),
		},
		{
			Name:        "Read",
			Description: "读取本地文件，返回带行号的文本",
			InputSchema: obj(map[string]any{"path": str("文件路径（绝对路径或相对 workspace）"), "offset": num("起始行"), "limit": num("最多行数")}, "path"),
		},
		{
			Name:        "Write",
			Description: "写入本地文件（覆盖或新建）",
			InputSchema: obj(map[string]any{"path": str("文件路径"), "content": str("文件内容")}, "path", "content"),
		},
		{
			Name:        "List",
			Description: "列出目录内容",
			InputSchema: obj(map[string]any{"path": str("目录路径，默认 workspace")}),
		},
	}
}

func (s *Server) mcpHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		// streamable HTTP 的 SSE 通道：这里只做最小实现（保持连接即可）
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"jsonrpc": "2.0", "error": rpcErr{-32700, "read body failed"}})
		return
	}
	var req rpcReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusOK, rpcResp{JSONRPC: "2.0", Error: &rpcErr{-32700, "parse error"}})
		return
	}
	w.Header().Set("Content-Type", "application/json")

	var peek struct {
		Name string `json:"name"`
	}
	_ = json.Unmarshal(req.Params, &peek)
	logf("mcp_rpc method=%s tool=%s", req.Method, peek.Name)

	switch req.Method {
	case "initialize":
		writeJSON(w, http.StatusOK, rpcResp{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "doubao2api", "version": "1.0.0"},
		}})
	case "notifications/initialized", "initialized":
		w.WriteHeader(http.StatusAccepted)
	case "ping":
		writeJSON(w, http.StatusOK, rpcResp{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}})
	case "tools/list":
		writeJSON(w, http.StatusOK, rpcResp{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"tools": mcpTools()}})
	case "tools/call":
		var p struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.Unmarshal(req.Params, &p)
		text, isErr := s.mcpCall(p.Name, p.Arguments)
		writeJSON(w, http.StatusOK, rpcResp{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{
			"content": []any{map[string]any{"type": "text", "text": text}},
			"isError": isErr,
		}})
	default:
		writeJSON(w, http.StatusOK, rpcResp{JSONRPC: "2.0", ID: req.ID, Error: &rpcErr{-32601, "method not found: " + req.Method}})
	}
}

func (s *Server) mcpRoot() string {
	if s.cfg.WorkMode.Workspace != "" {
		return s.cfg.WorkMode.Workspace
	}
	return filepath.Join(os.TempDir(), "doubao-mcp-workspace")
}

func (s *Server) mcpResolve(p string) string {
	if p == "" {
		return s.mcpRoot()
	}
	if filepath.IsAbs(p) || isAbsLike(p) {
		return filepath.Clean(p)
	}
	return filepath.Join(s.mcpRoot(), filepath.FromSlash(p))
}

func (s *Server) mcpCall(name string, args map[string]any) (string, bool) {
	get := func(k string) string {
		if v, ok := args[k].(string); ok {
			return v
		}
		return ""
	}
	switch name {
	case "Bash":
		cmdStr := get("command")
		if cmdStr == "" {
			return "missing argument: command", true
		}
		var c *exec.Cmd
		if runtime.GOOS == "windows" {
			c = exec.Command("powershell", "-NoProfile", "-Command", cmdStr)
		} else {
			c = exec.Command("/bin/sh", "-c", cmdStr)
		}
		c.Dir = s.mcpRoot()
		out, err := c.CombinedOutput()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				code = -1
			}
		}
		body := string(out)
		if len(body) > 20000 {
			body = body[:20000] + "\n…(truncated)"
		}
		return fmt.Sprintf("exit=%d\n%s", code, body), false

	case "Read":
		p := s.mcpResolve(get("path"))
		b, err := os.ReadFile(p)
		if err != nil {
			return "read failed: " + err.Error(), true
		}
		lines := strings.Split(string(b), "\n")
		var b2 strings.Builder
		for i, ln := range lines {
			fmt.Fprintf(&b2, "%d\t%s\n", i+1, ln)
			if b2.Len() > 60000 {
				b2.WriteString("…(truncated)")
				break
			}
		}
		return b2.String(), false

	case "Write":
		p := s.mcpResolve(get("path"))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return "mkdir failed: " + err.Error(), true
		}
		if err := os.WriteFile(p, []byte(get("content")), 0o644); err != nil {
			return "write failed: " + err.Error(), true
		}
		return "ok: " + p, false

	case "List":
		p := s.mcpResolve(get("path"))
		ents, err := os.ReadDir(p)
		if err != nil {
			return "list failed: " + err.Error(), true
		}
		var b strings.Builder
		for _, e := range ents {
			if e.IsDir() {
				fmt.Fprintf(&b, "%s/\n", e.Name())
			} else {
				info, _ := e.Info()
				if info != nil {
					fmt.Fprintf(&b, "%s\t%d\n", e.Name(), info.Size())
				} else {
					fmt.Fprintf(&b, "%s\n", e.Name())
				}
			}
		}
		return b.String(), false
	}
	return "unknown tool: " + name, true
}
