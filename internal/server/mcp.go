package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// MCP server（streamable HTTP / JSON-RPC 2.0）
//
// 豆包支持通过「个人 connector」接入外部 MCP 服务
// （/alice/office/skills/manage/connector/create_personal，mcp_config 支持
// SSE_HTTP / STREAMABLE_HTTP / STDIO 三种传输）。把本服务注册成 connector 之后，
// 模型会直接调用这里声明的工具，工具在 workspace 内安全执行。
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
			Description: "读取 workspace 内的本地文件，返回带行号的文本",
			InputSchema: obj(map[string]any{"path": str("文件路径（相对 workspace 或位于 workspace 内）"), "offset": num("起始行（从 1 开始）"), "limit": num("最多返回行数")}, "path"),
		},
		{
			Name:        "Write",
			Description: "写入 workspace 内的本地文件（覆盖或新建）",
			InputSchema: obj(map[string]any{"path": str("文件路径（限定在 workspace 内）"), "content": str("文件内容")}, "path", "content"),
		},
		{
			Name:        "List",
			Description: "列出 workspace 内的目录内容",
			InputSchema: obj(map[string]any{"path": str("目录路径，默认 workspace 根目录")}),
		},
	}
}

// mcpAuthorized 校验 /mcp 访问权限：
// 1) 配置了 mcp.token（或 DOUBAO2API_MCP_TOKEN）时，要求 Bearer / x-api-key / ?token= 常量时间匹配；
// 2) 未配置 token 时，仅允许本机回环访问（除非显式设置 mcp.allow_public=true），防止公网无鉴权 RCE。
func (s *Server) mcpAuthorized(r *http.Request) bool {
	if tok := s.cfg.MCP.Token; tok != "" {
		got := bearerToken(r)
		if got == "" {
			got = strings.TrimSpace(r.URL.Query().Get("token"))
		}
		return subtle.ConstantTimeCompare([]byte(got), []byte(tok)) == 1
	}
	if s.cfg.MCP.AllowPublic {
		return true
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			return true
		}
	}
	return false
}

func (s *Server) mcpHandler(w http.ResponseWriter, r *http.Request) {
	if !s.mcpAuthorized(r) {
		writeJSON(w, http.StatusForbidden, rpcResp{
			JSONRPC: "2.0",
			Error:   &rpcErr{-32001, "MCP 端点仅限本机或携带 mcp.token 访问"},
		})
		return
	}
	if r.Method == http.MethodGet {
		// streamable HTTP 的 SSE 通道：这里只做最小实现（保持连接即可）
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, rpcResp{JSONRPC: "2.0", Error: &rpcErr{-32700, "read body failed"}})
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
		text, isErr := s.mcpCall(r.Context(), p.Name, p.Arguments)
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
		return filepath.Clean(s.cfg.WorkMode.Workspace)
	}
	return filepath.Join(os.TempDir(), "doubao-mcp-workspace")
}

// resolveWithinRoot 把路径安全限制在 root 目录内，防止 ../ 目录穿越、绝对路径逃逸与前缀绕过。
func resolveWithinRoot(root, p string) (string, error) {
	absRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return "", err
	}
	var cand string
	trimmed := strings.TrimSpace(p)
	if trimmed == "" || trimmed == "." {
		cand = absRoot
	} else if filepath.IsAbs(trimmed) || isAbsLike(trimmed) {
		cand = filepath.Clean(trimmed)
	} else {
		cand = filepath.Join(absRoot, filepath.FromSlash(trimmed))
	}
	absCand, err := filepath.Abs(cand)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absRoot, absCand)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("路径越界，拒绝访问工作区之外的路径: %s", p)
	}
	return absCand, nil
}

func argInt(args map[string]any, k string) int {
	if args == nil {
		return 0
	}
	switch v := args[k].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	}
	return 0
}

func (s *Server) mcpCall(ctx context.Context, name string, args map[string]any) (string, bool) {
	get := func(k string) string {
		if v, ok := args[k].(string); ok {
			return v
		}
		return ""
	}
	root := s.mcpRoot()
	_ = os.MkdirAll(root, 0o755)

	switch name {
	case "Bash":
		cmdStr := get("command")
		if cmdStr == "" {
			return "missing argument: command", true
		}
		timeout := time.Duration(s.cfg.MCP.ExecTimeoutSeconds) * time.Second
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		cctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		var c *exec.Cmd
		if runtime.GOOS == "windows" {
			c = exec.CommandContext(cctx, "powershell", "-NoProfile", "-Command", cmdStr)
		} else {
			c = exec.CommandContext(cctx, "/bin/sh", "-c", cmdStr)
		}
		c.Dir = root
		out, err := c.CombinedOutput()
		if errors.Is(cctx.Err(), context.DeadlineExceeded) {
			return fmt.Sprintf("command timed out after %s\n%s", timeout, truncate(string(out), 4000)), true
		}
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
			body = truncate(body, 20000) + "\n…(truncated)"
		}
		return fmt.Sprintf("exit=%d\n%s", code, body), false

	case "Read":
		p, err := resolveWithinRoot(root, get("path"))
		if err != nil {
			return err.Error(), true
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return "read failed: " + err.Error(), true
		}
		lines := strings.Split(string(b), "\n")
		start := argInt(args, "offset")
		if start < 1 {
			start = 1
		}
		limit := argInt(args, "limit")
		var b2 strings.Builder
		emitted := 0
		for i := start - 1; i < len(lines); i++ {
			if limit > 0 && emitted >= limit {
				break
			}
			fmt.Fprintf(&b2, "%d\t%s\n", i+1, lines[i])
			emitted++
			if b2.Len() > 60000 {
				b2.WriteString("…(truncated)")
				break
			}
		}
		return b2.String(), false

	case "Write":
		p, err := resolveWithinRoot(root, get("path"))
		if err != nil {
			return err.Error(), true
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return "mkdir failed: " + err.Error(), true
		}
		if err := os.WriteFile(p, []byte(get("content")), 0o644); err != nil {
			return "write failed: " + err.Error(), true
		}
		return "ok: " + p, false

	case "List":
		p, err := resolveWithinRoot(root, get("path"))
		if err != nil {
			return err.Error(), true
		}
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
