package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
)

func newAuditTestServer(t *testing.T, baseURL string, extra func(cfg map[string]any)) (*Server, string) {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	ws := filepath.Join(tmp, "ws")

	cfg := map[string]any{
		"listen":        "127.0.0.1:0",
		"api_keys":      []string{"sk-down"},
		"accounts":      []map[string]any{{"name": "a1", "cookie": "sessionid=test1"}, {"name": "a2", "cookie": "sessionid=test2"}},
		"default_model": "doubao",
		"models":        []string{"doubao", "deepseek"},
		"model_aliases": map[string]string{"doubao": "9", "deepseek": "person-deepseek-v4-1-flash-261017"},
		"work_mode":     map[string]any{"enabled": true, "enable_sandbox": false, "workspace": ws},
		"upstream": map[string]any{
			"chat_url":          baseURL + "/chat/completion",
			"heartbeat_seconds": 30,
			"timeout_seconds":   30,
			"flatten_history":   true,
		},
		"pool": map[string]any{"deterministic": true, "sticky_ttl": "1m"},
	}
	if extra != nil {
		extra(cfg)
	}
	raw, _ := json.Marshal(cfg)
	p := filepath.Join(tmp, "config.json")
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatalf("write cfg: %v", err)
	}
	c, err := config.Load(p)
	if err != nil {
		t.Fatalf("load cfg: %v", err)
	}
	return New(c), ws
}

// 1. /mcp 鉴权：默认拒绝非回环未鉴权公网请求，允许本机回环或携带 mcp.token。
func TestMCPAuthAndPathConfinement(t *testing.T) {
	s, ws := newAuditTestServer(t, "http://127.0.0.1:1", func(cfg map[string]any) {
		cfg["mcp"] = map[string]any{"token": "mcp-secret", "exec_timeout_seconds": 5}
	})

	// 无令牌远程访问 → 403
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	req.RemoteAddr = "203.0.113.10:55555"
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 without token, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 携带正确 mcp.token → 200
	reqOK := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	reqOK.RemoteAddr = "203.0.113.10:55555"
	reqOK.Header.Set("Authorization", "Bearer mcp-secret")
	recOK := httptest.NewRecorder()
	s.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK || !strings.Contains(recOK.Body.String(), `"Bash"`) {
		t.Fatalf("expected 200 with valid token, got %d body=%s", recOK.Code, recOK.Body.String())
	}

	// 路径穿越（../）与逃逸绝对路径均应被拒绝
	for _, badPath := range []string{"../config.json", "../../etc/passwd", filepath.Join(filepath.Dir(ws), "config.json")} {
		txt, isErr := s.mcpCall(context.Background(), "Read", map[string]any{"path": badPath})
		if !isErr {
			t.Fatalf("Read(%q) should fail path confinement, got: %s", badPath, txt)
		}
		txtW, isErrW := s.mcpCall(context.Background(), "Write", map[string]any{"path": badPath, "content": "pwn"})
		if !isErrW {
			t.Fatalf("Write(%q) should fail path confinement, got: %s", badPath, txtW)
		}
	}

	// 合法写入与 Read offset/limit 分页
	if txt, isErr := s.mcpCall(context.Background(), "Write", map[string]any{"path": "sub/demo.txt", "content": "L1\nL2\nL3\nL4"}); isErr {
		t.Fatalf("Write inside workspace failed: %s", txt)
	}
	got, isErr := s.mcpCall(context.Background(), "Read", map[string]any{"path": "sub/demo.txt", "offset": float64(2), "limit": float64(2)})
	if isErr || got != "2\tL2\n3\tL3\n" {
		t.Fatalf("Read offset/limit = (%q, %v), want %q", got, isErr, "2\tL2\n3\tL3\n")
	}

	// 未配 token 时默认仅回环放行，远程 403
	sLocal, _ := newAuditTestServer(t, "http://127.0.0.1:1", nil)
	rRemote := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	rRemote.RemoteAddr = "198.51.100.5:1234"
	recRemote := httptest.NewRecorder()
	sLocal.ServeHTTP(recRemote, rRemote)
	if recRemote.Code != http.StatusForbidden {
		t.Fatalf("unauthenticated remote /mcp should be 403, got %d", recRemote.Code)
	}
	rLoop := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	rLoop.RemoteAddr = "127.0.0.1:1234"
	recLoop := httptest.NewRecorder()
	sLocal.ServeHTTP(recLoop, rLoop)
	if recLoop.Code != http.StatusOK {
		t.Fatalf("loopback /mcp should be 200, got %d", recLoop.Code)
	}
}

// 2. agentApplyWorkspace：禁止上游覆盖越界根目录、禁止前缀绕过与删除根目录。
func TestAgentWorkspaceConfinement(t *testing.T) {
	s, ws := newAuditTestServer(t, "http://127.0.0.1:1", nil)
	outside := filepath.Join(filepath.Dir(ws), "ws-evil")
	_ = os.MkdirAll(ws, 0o755)
	_ = os.WriteFile(filepath.Join(ws, "keep.txt"), []byte("safe"), 0o644)

	payload, _ := json.Marshal(map[string]any{
		"workspace": map[string]any{"root": outside},
		"operations": []map[string]any{
			{"type": "write_file", "path": "../ws-evil/pwn.txt", "content": "bad"},
			{"type": "remove_dir", "path": "."},
			{"type": "write_file", "path": "ok.txt", "content": "good"},
		},
	})
	s.agentApplyWorkspace(context.Background(), config.Account{}, "sb-1", string(payload))

	if _, err := os.Stat(filepath.Join(outside, "pwn.txt")); err == nil {
		t.Fatal("prefix bypass / untrusted root wrote outside workspace!")
	}
	if _, err := os.Stat(filepath.Join(ws, "keep.txt")); err != nil {
		t.Fatal("remove_dir '.' deleted workspace root!")
	}
	if b, err := os.ReadFile(filepath.Join(ws, "ok.txt")); err != nil || string(b) != "good" {
		t.Fatalf("valid write inside workspace failed: %v %q", err, string(b))
	}
}

// 3. agentToolMessages：doubao.Msg 保留 tool_call_id，能提取 IDE 回传的工具结果。
func TestAgentToolMessagesPreservesToolCallID(t *testing.T) {
	raw := `{"model":"deepseek","messages":[{"role":"user","content":"run"},{"role":"tool","tool_call_id":"call_123","content":"exit=0 ok"}]}`
	var req doubao.ChatRequest
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	res := agentToolMessages(&req)
	if res["call_123"] != "exit=0 ok" {
		t.Fatalf("agentToolMessages = %+v, want call_123='exit=0 ok'", res)
	}
}

// 4. agent_bridge 默认开启下：流式请求记录 usage，且 401 不对同一账号重复双发。
func TestAgentBridgeRecordsUsageAndNoDoubleSend(t *testing.T) {
	var mu sync.Mutex
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		c := calls
		mu.Unlock()
		if c == 1 {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"expired"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: CHUNK_DELTA\ndata: {\"text\":\"你好世界\"}\n\nevent: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n")
	}))
	defer srv.Close()

	s, _ := newAuditTestServer(t, srv.URL, nil)
	rec := post(t, s, `{"model":"doubao","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	gotCalls := calls
	mu.Unlock()
	if gotCalls != 2 {
		t.Fatalf("expected exactly 2 upstream calls (a1 401 -> a2 200), got %d (double-send bug!)", gotCalls)
	}
	// 确认用量已写入 usage.jsonl
	usageRaw, err := os.ReadFile(s.usagePath())
	if err != nil || !strings.Contains(string(usageRaw), `"model":"doubao"`) {
		t.Fatalf("usage not recorded under default agent_bridge: err=%v content=%q", err, string(usageRaw))
	}
}

// 5. Cookie 更新复活停用账号、/admin/reload 同步移出停用账号、/admin/accounts/enable 手动恢复。
func TestAdminCookieReviveEnableAndReloadSync(t *testing.T) {
	s, _ := newAuditTestServer(t, "http://127.0.0.1:1", nil)
	s.pool.NoteAuthFailure("a1", "401")
	if s.pool.Healthy() != 1 {
		t.Fatalf("expected healthy=1, got %d", s.pool.Healthy())
	}

	// /admin/cookie 复活 a1
	req := httptest.NewRequest(http.MethodPost, "/admin/cookie", strings.NewReader(`{"name":"a1","cookie":"sessionid=new"}`))
	req.RemoteAddr = "127.0.0.1:1234"
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || s.pool.Healthy() != 2 {
		t.Fatalf("adminSetCookie did not revive a1: code=%d healthy=%d", rec.Code, s.pool.Healthy())
	}

	// /admin/accounts/enable 复活 a2
	s.pool.NoteAuthFailure("a2", "403")
	enReq := httptest.NewRequest(http.MethodPost, "/admin/accounts/enable?name=a2", nil)
	enReq.RemoteAddr = "127.0.0.1:1234"
	enRec := httptest.NewRecorder()
	s.ServeHTTP(enRec, enReq)
	if enRec.Code != http.StatusOK || s.pool.Healthy() != 2 {
		t.Fatalf("adminEnable did not revive a2: code=%d healthy=%d", enRec.Code, s.pool.Healthy())
	}

	// /admin/reload 新增 f1，再从文件移除 f1 → 网关同步移除
	accPath := s.accountsPath()
	_ = os.WriteFile(accPath, []byte(`{"accounts":[{"name":"f1","cookie":"sessionid=f1"}]}`), 0o600)
	rl1 := httptest.NewRequest(http.MethodPost, "/admin/reload", nil)
	rl1.RemoteAddr = "127.0.0.1:1234"
	s.ServeHTTP(httptest.NewRecorder(), rl1)
	if s.pool.Len() != 3 {
		t.Fatalf("expected 3 accounts after reload add, got %d", s.pool.Len())
	}
	_ = os.WriteFile(accPath, []byte(`{"accounts":[]}`), 0o600)
	rl2 := httptest.NewRequest(http.MethodPost, "/admin/reload", nil)
	rl2.RemoteAddr = "127.0.0.1:1234"
	s.ServeHTTP(httptest.NewRecorder(), rl2)
	if s.pool.Len() != 2 {
		t.Fatalf("expected f1 removed after reload, got total=%d", s.pool.Len())
	}
}

// 6. SSRF 防护、UTF-8 安全截断、UUID 唯一性、reasoning_effort 归一、brief 兜底。
func TestSecurityAndHelpers(t *testing.T) {
	s, _ := newAuditTestServer(t, "http://127.0.0.1:1", nil)
	for _, badURL := range []string{"http://www.doubao.com/x", "https://169.254.169.254/latest", "https://evil.com/doubao.com"} {
		if _, err := s.followForCookies(context.Background(), badURL); err == nil {
			t.Fatalf("followForCookies(%q) should reject SSRF URL", badURL)
		}
	}

	cut := truncate("你好世界测试截断", 7)
	if !utf8.ValidString(cut) {
		t.Fatalf("truncate produced invalid UTF-8: %q", cut)
	}

	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		u := newUUID()
		if seen[u] {
			t.Fatalf("newUUID collision: %s", u)
		}
		seen[u] = true
	}

	if normalizeEffort("low") != "3" || normalizeEffort("high") != "5" || normalizeEffort("none") != "0" {
		t.Fatalf("normalizeEffort failed")
	}
}
