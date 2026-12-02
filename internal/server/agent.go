package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
)

var regexpSandbox = regexp.MustCompile(`"sandbox_id"\s*:\s*"([^"]+)"`)

// Agent Bridge：把豆包工作模式的「服务端下发 cmd_call → 客户端执行」循环，
// 桥接成 OpenAI 的 tool_calls 协议，让第三方 IDE 用**自己的工具**执行。
//
// 协议实证见 docs/AGENT-PROTOCOL.md：
//   chat/completion → msg/ack 取 cmd_call → 本地执行 → upload_tool_call_result → msg/complete

// ideTools 是交给 IDE 执行的工具（本地文件/命令类）。
var ideTools = map[string]bool{
	"Bash": true, "BashOutput": true, "KillShell": true,
	"Read": true, "Write": true, "Edit": true, "MultiEdit": true,
	"Glob": true, "Grep": true, "LS": true, "NotebookEdit": true,
}

// internalTools 由网关自己处理（不打扰 IDE），例如工作区初始化。
var internalTools = map[string]bool{
	"local.workspace.apply": true,
}

func (p pendingCall) Arguments() string {
	if p.Input == "" {
		return "{}"
	}
	return p.Input
}

type pendingCall struct {
	ToolCallID string `json:"tool_call_id"`
	Name       string `json:"name"`
	Input      string `json:"input"`
	MsgID      string `json:"msg_id"`
}

type agentSession struct {
	SandboxID string        `json:"sandbox_id"`
	AgentID   string        `json:"agent_id"`
	ConvID    string        `json:"conv_id"`
	Account   string        `json:"account"`
	Pending   []pendingCall `json:"pending"`
	NextSeq   int           `json:"next_seq"`
	Updated   time.Time     `json:"updated"`
}

var (
	agentMu   sync.Mutex
	agentSess = map[string]*agentSession{}
	// convKey -> 本轮请求使用的 unique_key（同时充当 agent_id）
	agentKeyByConv sync.Map
)

// agentBridgeEnabled 默认开启（按需求）：把工作模式的 cmd_call 桥接成 OpenAI tool_calls。
// 若上游不下发工具调用，会自动退化为普通文本对话，不影响原有行为。
// 需要关闭时配置 "agent_bridge": {"enabled": false}。
func (s *Server) agentBridgeEnabled() bool {
	if s.cfg.AgentBridge.Enabled == nil {
		return true
	}
	return *s.cfg.AgentBridge.Enabled
}

func agentGet(key string) *agentSession {
	agentMu.Lock()
	defer agentMu.Unlock()
	s := agentSess[key]
	if s != nil && time.Since(s.Updated) > 30*time.Minute {
		delete(agentSess, key)
		return nil
	}
	return s
}

func agentPut(key string, s *agentSession) {
	agentMu.Lock()
	defer agentMu.Unlock()
	s.Updated = time.Now()
	agentSess[key] = s
	// 顺手清理过期
	for k, v := range agentSess {
		if time.Since(v.Updated) > 30*time.Minute {
			delete(agentSess, k)
		}
	}
}

// agentPost 向 tool_local 系列接口发请求（Cookie 鉴权，无签名）。
func (s *Server) agentPost(ctx context.Context, acct config.Account, path string, payload any) ([]byte, error) {
	buf, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	url := "https://www.doubao.com" + path +
		"?version_code=20800&language=zh&device_platform=web&os=windows&doubao_device_platform=desktop&aid=582478"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "*/*")
	req.Header.Set("agw-js-conv", "str, str")
	req.Header.Set("User-Agent", s.cfg.Upstream.UserAgent)
	req.Header.Set("Referer", "https://www.doubao.com/")
	req.Header.Set("Cookie", acct.Cookie)
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return raw, fmt.Errorf("tool_local %s HTTP %d: %s", path, resp.StatusCode, truncate(string(raw), 160))
	}
	return raw, nil
}

// agentAck 拉取指定消息，返回其中的 cmd_call 列表。
func (s *Server) agentAck(ctx context.Context, acct config.Account, msgIDs []string) ([]map[string]any, error) {
	raw, err := s.agentPost(ctx, acct, "/alice/office/tool_local/msg/ack",
		map[string]any{"msg_ids": msgIDs})
	if err != nil {
		return nil, err
	}
	var payload struct {
		Data struct {
			Msgs []struct {
				Body map[string]any `json:"body"`
			} `json:"msgs"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(payload.Data.Msgs))
	for _, m := range payload.Data.Msgs {
		if cc, ok := m.Body["cmd_call"].(map[string]any); ok {
			out = append(out, cc)
		}
	}
	return out, nil
}

// agentComplete 标记消息处理完毕。
func (s *Server) agentComplete(ctx context.Context, acct config.Account, msgID string) {
	_, _ = s.agentPost(ctx, acct, "/alice/office/tool_local/msg/complete",
		map[string]any{"msg_id": msgID})
}

// agentUpload 回传工具结果。
func (s *Server) agentUpload(ctx context.Context, acct config.Account, sandboxID string, result map[string]any) error {
	_, err := s.agentPost(ctx, acct, "/alice/office/tool_local/upload_tool_call_result",
		map[string]any{"sandbox_id": sandboxID, "tool_result": result})
	return err
}

// agentHandleCall 处理一条 cmd_call：内部工具就地执行并回传；IDE 工具交给调用方。
// 返回 (交给 IDE 的 pending, 是否终止本轮)。
func (s *Server) agentHandleCall(ctx context.Context, acct config.Account, sess *agentSession,
	call map[string]any) (pendingCall, bool) {

	name, _ := call["name"].(string)
	id, _ := call["id"].(string)
	input, _ := call["input"].(string)
	meta, _ := call["agent_meta"].(map[string]any)
	msgID, _ := meta["msg_id"].(string)
	if sb, ok := meta["sandbox_id"].(string); ok && sb != "" {
		sess.SandboxID = sb
	}
	if cid, ok := meta["conversation_id"].(string); ok && cid != "" {
		sess.ConvID = cid
	}
	if aid, ok := meta["agent_id"].(string); ok && aid != "" {
		sess.AgentID = aid
	}

	// 内部工具：直接执行并回传，不打断对话
	if internalTools[name] {
		s.agentApplyWorkspace(ctx, acct, sess, input)
		s.agentComplete(ctx, acct, msgID)
		logf("agent_internal name=%s msg=%s", name, msgID)
		return pendingCall{}, false
	}

	// IDE 工具：ack + complete 由调用方在结果回传时做
	if !ideTools[name] {
		// 未知工具：回一个错误结果，避免服务端一直等
		_ = s.agentUpload(ctx, acct, sess.SandboxID, map[string]any{
			"id": id, "name": name, "isError": true,
			"content": []any{map[string]any{"type": "text", "text": "unsupported tool: " + name}},
		})
		s.agentComplete(ctx, acct, msgID)
		logf("agent_unsupported name=%s", name)
		return pendingCall{}, false
	}

	return pendingCall{ToolCallID: id, Name: name, Input: input, MsgID: msgID}, true
}

// agentApplyWorkspace 真正执行 local.workspace.apply：
// 按 operations 在 workspace 根目录下落盘（ensure_dir / ensure_file / write_file）。
func (s *Server) agentApplyWorkspace(ctx context.Context, acct config.Account, sess *agentSession, input string) {
	var req struct {
		Workspace struct {
			Root string `json:"root"`
		} `json:"workspace"`
		Operations []struct {
			Type    string `json:"type"`
			Path    string `json:"path"`
			Mode    string `json:"mode"`
			Content string `json:"content"`
		} `json:"operations"`
	}
	_ = json.Unmarshal([]byte(input), &req)

	root := s.cfg.WorkMode.Workspace
	if root == "" {
		root = filepath.Join(os.TempDir(), "doubao-agent-workspace")
	}
	if req.Workspace.Root != "" && isAbsLike(req.Workspace.Root) {
		root = req.Workspace.Root
	}
	_ = os.MkdirAll(root, 0o755)

	applied, failed := 0, 0
	var notes []string
	for _, op := range req.Operations {
		target := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(op.Path, "/")))
		clean := filepath.Clean(target)
		if !strings.HasPrefix(clean, filepath.Clean(root)) {
			failed++
			notes = append(notes, "deny:"+op.Path)
			continue
		}
		var err error
		switch op.Type {
		case "ensure_dir":
			err = os.MkdirAll(clean, 0o755)
		case "ensure_file":
			err = os.MkdirAll(filepath.Dir(clean), 0o755)
			if err == nil {
				var f *os.File
				f, err = os.OpenFile(clean, os.O_CREATE, 0o644)
				if f != nil {
					f.Close()
				}
			}
		case "write_file":
			err = os.MkdirAll(filepath.Dir(clean), 0o755)
			if err == nil {
				flags := os.O_CREATE | os.O_WRONLY
				if op.Mode == "append" {
					flags |= os.O_APPEND
				} else {
					flags |= os.O_TRUNC
				}
				var f *os.File
				f, err = os.OpenFile(clean, flags, 0o644)
				if err == nil {
					_, err = f.WriteString(op.Content)
					f.Close()
				}
			}
		case "remove_file", "remove_dir":
			err = os.RemoveAll(clean)
		default:
			// 未知操作：忽略但不算失败
		}
		if err != nil {
			failed++
			notes = append(notes, "err:"+op.Type+":"+err.Error())
			logf("agent_ws_err op=%s path=%s err=%v", op.Type, op.Path, err)
		} else {
			applied++
		}
	}

	summary := fmt.Sprintf("applied=%d failed=%d", applied, failed)
	if len(notes) > 0 {
		summary += " " + strings.Join(notes, ";")
	}
	_ = s.agentUpload(ctx, acct, sess.SandboxID, map[string]any{
		"id": "ws-" + shortHash(input), "name": "local.workspace.apply", "isError": failed > 0,
		"content": []any{map[string]any{"type": "text", "text": summary}},
		"structured_result": map[string]any{"data": map[string]any{
			"applied": applied, "failed": failed, "root": root,
		}},
	})
	logf("agent_ws_apply applied=%d failed=%d root=%s", applied, failed, root)
}

// agentUploadResults 把 IDE 回传的 tool 消息写回豆包，然后清空 pending。
func (s *Server) agentUploadResults(ctx context.Context, acct config.Account, sess *agentSession,
	results map[string]string) {

	for _, p := range sess.Pending {
		text, ok := results[p.ToolCallID]
		if !ok {
			continue
		}
		_ = s.agentUpload(ctx, acct, sess.SandboxID, map[string]any{
			"id": p.ToolCallID, "name": p.Name, "isError": false,
			"content":           []any{map[string]any{"type": "text", "text": text}},
			"structured_result": map[string]any{"data": map[string]any{"text": text}},
		})
		s.agentComplete(ctx, acct, p.MsgID)
		logf("agent_upload name=%s id=%s len=%d", p.Name, p.ToolCallID, len(text))
	}
	sess.Pending = nil
}

// agentToolMessages 收集请求里 role=tool 的结果，key=tool_call_id。
func agentToolMessages(req any) map[string]string {
	out := map[string]string{}
	type msg struct {
		Role       string          `json:"role"`
		ToolCallID string          `json:"tool_call_id"`
		Content    json.RawMessage `json:"content"`
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return out
	}
	var wrapper struct {
		Messages []msg `json:"messages"`
	}
	if json.Unmarshal(raw, &wrapper) != nil {
		return out
	}
	for _, m := range wrapper.Messages {
		if m.Role != "tool" || m.ToolCallID == "" {
			continue
		}
		var s string
		if json.Unmarshal(m.Content, &s) == nil {
			out[m.ToolCallID] = s
			continue
		}
		var parts []struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(m.Content, &parts) == nil {
			var b strings.Builder
			for _, p := range parts {
				b.WriteString(p.Text)
			}
			out[m.ToolCallID] = b.String()
		}
	}
	return out
}

// agentPoll 轮询 msg/ack 抓 cmd_call。
// 序号不一定连续，按窗口扫描；空响应不推进序号，避免跳过后续消息。
func (s *Server) agentPoll(ctx context.Context, acct config.Account, sess *agentSession,
	done <-chan struct{}) (pendingCall, bool) {

	const window = 8
	errs := 0
	for {
		select {
		case <-ctx.Done():
			return pendingCall{}, false
		case <-done:
			return pendingCall{}, false
		default:
		}

		base := sess.NextSeq
		if base < 0 {
			base = 0
		}
		ids := make([]string, 0, window)
		for i := 0; i < window; i++ {
			ids = append(ids, fmt.Sprintf("%s:%s:%s:message:%d", sess.AgentID, acct.DeviceID, "582478", base+i))
		}
		calls, err := s.agentAck(ctx, acct, ids)
		if err != nil {
			errs++
			logf("agent_ack_err base=%d n=%d err=%v", base, errs, err)
			if errs >= 5 {
				logf("agent_ack_giveup base=%d", base)
				return pendingCall{}, false
			}
			time.Sleep(300 * time.Millisecond)
			continue
		}
		errs = 0
		if len(calls) == 0 {
			time.Sleep(400 * time.Millisecond)
			continue
		}
		logf("agent_ack_hit base=%d calls=%d", base, len(calls))
		for _, call := range calls {
			if p, stop := s.agentHandleCall(ctx, acct, sess, call); stop {
				sess.NextSeq = base + window
				return p, true
			}
		}
		sess.NextSeq = base + window
	}
}


// agentSink 把上游 SSE 转成 OpenAI 流，同时把 agent 元信息写进会话。
type agentSink struct {
	s      *Server
	w      http.ResponseWriter
	fl     http.Flusher
	id     string
	created int64
	sess   *agentSession
	convID string
	wrote  bool
}

func (a *agentSink) OnText(t string) {
	a.wrote = true
	writeChunk(a.w, a.fl, a.id, a.created, map[string]any{"content": t}, nil)
}

func (a *agentSink) OnReasoning(t string) {
	writeChunk(a.w, a.fl, a.id, a.created, map[string]any{"reasoning_content": t}, nil)
}

func (a *agentSink) OnConversation(conv, sec string) {
	if conv != "" {
		a.convID = conv
		a.sess.ConvID = conv
	}
}

func (a *agentSink) OnFinish(endType int, brief string) {
	if brief != "" && !a.wrote {
		writeChunk(a.w, a.fl, a.id, a.created, map[string]any{"content": brief}, nil)
	}
}

// forwardAgentWithTools 在工作模式下并行轮询 tool_local 队列：
// 命中 IDE 工具就中断上游流、把工具作为 OpenAI tool_calls 返回给客户端。
func (s *Server) forwardAgentWithTools(w http.ResponseWriter, r *http.Request, req *doubao.ChatRequest,
	body []byte, acct config.Account, convKey string, started time.Time) (int, bool) {

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	logf("agent_enter conv=%s stream=%v", convKey, req.Stream)

	ukAny, _ := agentKeyByConv.Load(convKey)
	uk, _ := ukAny.(string)

	sess := agentGet(convKey)
	if sess == nil {
		sess = &agentSession{Account: acct.Name}
	}
	sess.AgentID = uk
	if m := regexpSandbox.FindSubmatch(body); len(m) > 1 {
		sess.SandboxID = string(m[1])
	}

	// 先回填上一轮 IDE 工具结果，服务端才会继续往下跑
	if len(sess.Pending) > 0 {
		results := agentToolMessages(&req)
		s.agentUploadResults(ctx, acct, sess, results)
	}
	agentPut(convKey, sess)

	target, err := s.buildURL(acct)
	if err != nil {
		return 0, false
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return 0, false
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Accept", "*/*")
	hreq.Header.Set("agw-js-conv", "str, str")
	hreq.Header.Set("last-event-id", "undefined")
	hreq.Header.Set("x-flow-trace", "04-0000000000000000000000000000000-0000000000000000-01")
	hreq.Header.Set("User-Agent", s.cfg.Upstream.UserAgent)
	hreq.Header.Set("Referer", "https://www.doubao.com/")
	hreq.Header.Set("Cookie", acct.Cookie)

	resp, err := s.http.Do(hreq)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			resp.Body.Close()
		}
		return 0, false // 交回普通转发路径（含换号重试逻辑）
	}
	defer resp.Body.Close()

	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)

	id := "chatcmpl-" + shortHash(uk+acct.Name)
	created := started.Unix()
	sk := &agentSink{s: s, w: w, fl: fl, id: id, created: created, sess: sess}

	// 轮询工具队列
	var pending pendingCall
	var mu sync.Mutex
	done := make(chan struct{})
	go func() {
		if uk == "" || acct.DeviceID == "" {
			return
		}
		if p, ok := s.agentPoll(ctx, acct, sess, done); ok {
			mu.Lock()
			pending = p
			mu.Unlock()
			cancel() // 打断上游流，交给客户端执行工具
		}
	}()

	err = doubao.Pump(resp.Body, sk)
	close(done)

	if sk.convID != "" {
		s.setConv(convKey, sk.convID, "")
	}

	mu.Lock()
	pc := pending
	mu.Unlock()

	if pc.ToolCallID != "" {
		sess.Pending = append(sess.Pending, pc)
		agentPut(convKey, sess)
		// 以 tool_calls 收尾
		writeChunk(w, fl, id, created, map[string]any{
			"tool_calls": []any{map[string]any{
				"index": 0, "id": pc.ToolCallID, "type": "function",
				"function": map[string]any{"name": pc.Name, "arguments": pc.Arguments()},
			}},
		}, nil)
		fin := "tool_calls"
		writeChunk(w, fl, id, created, map[string]any{}, &fin)
		fmt.Fprint(w, "data: [DONE]\n\n")
		if fl != nil {
			fl.Flush()
		}
		logf("agent_tool_call name=%s id=%s conv=%s err=%v", pc.Name, pc.ToolCallID, convKey, err)
		return http.StatusOK, true
	}

	// 没有工具：正常收尾
	if err != nil {
		logf("agent_pump_err conv=%s err=%v", convKey, err)
	}
	fin := "stop"
	writeChunk(w, fl, id, created, map[string]any{}, &fin)
	fmt.Fprint(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
	return http.StatusOK, true
}

// isAbsLike 判断路径是否形如绝对路径（Win 盘符或 / 开头）。
func isAbsLike(p string) bool {
	if strings.HasPrefix(p, "/") {
		return true
	}
	return len(p) >= 3 && p[1] == ':' && (p[2] == '\\' || p[2] == '/')
}
