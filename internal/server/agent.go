package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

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
	mu        sync.Mutex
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

func agentDelete(key string) {
	if key == "" {
		return
	}
	agentMu.Lock()
	delete(agentSess, key)
	agentMu.Unlock()
}

// upstreamOrigin 返回上游接口域名根地址（默认 https://www.doubao.com，测试可随 ChatURL 指向本地 mock）。
func (s *Server) upstreamOrigin() string {
	if raw := strings.TrimSpace(s.cfg.Upstream.ChatURL); raw != "" {
		if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
			return u.Scheme + "://" + u.Host
		}
	}
	return "https://www.doubao.com"
}

// agentPost 向 tool_local 系列接口发请求（Cookie 鉴权，无签名）。
func (s *Server) agentPost(ctx context.Context, acct config.Account, path string, payload any) ([]byte, error) {
	buf, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	u := s.upstreamOrigin() + path +
		"?version_code=20800&language=zh&device_platform=web&os=windows&doubao_device_platform=desktop&aid=582478"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "*/*")
	req.Header.Set("agw-js-conv", "str, str")
	req.Header.Set("User-Agent", s.cfg.Upstream.UserAgent)
	req.Header.Set("Referer", "https://www.doubao.com/")
	req.Header.Set("Cookie", acct.Cookie)
	resp, err := s.httpClientFor(acct).Do(req)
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

	sess.mu.Lock()
	if sb, ok := meta["sandbox_id"].(string); ok && sb != "" {
		sess.SandboxID = sb
	}
	if cid, ok := meta["conversation_id"].(string); ok && cid != "" {
		sess.ConvID = cid
	}
	if aid, ok := meta["agent_id"].(string); ok && aid != "" {
		sess.AgentID = aid
	}
	sandboxID := sess.SandboxID
	sess.mu.Unlock()

	// 内部工具：直接执行并回传，不打断对话
	if internalTools[name] {
		s.agentApplyWorkspace(ctx, acct, sandboxID, input)
		s.agentComplete(ctx, acct, msgID)
		logf("agent_internal name=%s msg=%s", name, msgID)
		return pendingCall{}, false
	}

	// IDE 工具：ack + complete 由调用方在结果回传时做
	if !ideTools[name] {
		// 未知工具：回一个错误结果，避免服务端一直等
		_ = s.agentUpload(ctx, acct, sandboxID, map[string]any{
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
// 按 operations 严格限定在配置 workspace 根目录下落盘，拒绝越界路径与删除根目录。
func (s *Server) agentApplyWorkspace(ctx context.Context, acct config.Account, sandboxID, input string) {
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

	baseRoot := s.cfg.WorkMode.Workspace
	if baseRoot == "" {
		baseRoot = filepath.Join(os.TempDir(), "doubao-agent-workspace")
	}
	root := baseRoot
	// 只允许上游指定位于 baseRoot 之内的子目录，绝不允许覆盖到磁盘任意路径
	if req.Workspace.Root != "" {
		if sub, err := resolveWithinRoot(baseRoot, req.Workspace.Root); err == nil {
			root = sub
		}
	}
	absRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		absRoot = filepath.Clean(root)
	}
	_ = os.MkdirAll(absRoot, 0o755)

	applied, failed := 0, 0
	var notes []string
	for _, op := range req.Operations {
		clean, err := resolveWithinRoot(absRoot, strings.TrimPrefix(op.Path, "/"))
		if err != nil {
			failed++
			notes = append(notes, "deny:"+op.Path)
			continue
		}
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
			if clean == absRoot {
				err = fmt.Errorf("拒绝删除工作区根目录")
			} else {
				err = os.RemoveAll(clean)
			}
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
	_ = s.agentUpload(ctx, acct, sandboxID, map[string]any{
		"id": "ws-" + shortHash(input), "name": "local.workspace.apply", "isError": failed > 0,
		"content": []any{map[string]any{"type": "text", "text": summary}},
		"structured_result": map[string]any{"data": map[string]any{
			"applied": applied, "failed": failed, "root": absRoot,
		}},
	})
	logf("agent_ws_apply applied=%d failed=%d root=%s", applied, failed, absRoot)
}

// agentUploadResults 把 IDE 回传的 tool 消息写回豆包，然后清空 pending。
func (s *Server) agentUploadResults(ctx context.Context, acct config.Account, sess *agentSession,
	results map[string]string) {

	sess.mu.Lock()
	pending := append([]pendingCall(nil), sess.Pending...)
	sandboxID := sess.SandboxID
	sess.Pending = nil
	sess.mu.Unlock()

	for _, p := range pending {
		text, ok := results[p.ToolCallID]
		if !ok {
			continue
		}
		_ = s.agentUpload(ctx, acct, sandboxID, map[string]any{
			"id": p.ToolCallID, "name": p.Name, "isError": false,
			"content":           []any{map[string]any{"type": "text", "text": text}},
			"structured_result": map[string]any{"data": map[string]any{"text": text}},
		})
		s.agentComplete(ctx, acct, p.MsgID)
		logf("agent_upload name=%s id=%s len=%d", p.Name, p.ToolCallID, len(text))
	}
}

// agentToolMessages 收集请求里 role=tool 的结果，key=tool_call_id。
func agentToolMessages(req *doubao.ChatRequest) map[string]string {
	out := map[string]string{}
	if req == nil {
		return out
	}
	for _, m := range req.Messages {
		if m.Role != "tool" || m.ToolCallID == "" {
			continue
		}
		out[m.ToolCallID] = m.Text()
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

		sess.mu.Lock()
		base := sess.NextSeq
		if base < 0 {
			base = 0
		}
		agentID := sess.AgentID
		sess.mu.Unlock()

		ids := make([]string, 0, window)
		for i := 0; i < window; i++ {
			ids = append(ids, fmt.Sprintf("%s:%s:%s:message:%d", agentID, acct.DeviceID, "582478", base+i))
		}
		calls, err := s.agentAck(ctx, acct, ids)
		if err != nil {
			if ctx.Err() != nil {
				return pendingCall{}, false
			}
			errs++
			logf("agent_ack_err base=%d n=%d err=%v", base, errs, err)
			if errs >= 5 {
				logf("agent_ack_giveup base=%d", base)
				return pendingCall{}, false
			}
			tm := time.NewTimer(300 * time.Millisecond)
			select {
			case <-ctx.Done():
				tm.Stop()
				return pendingCall{}, false
			case <-done:
				tm.Stop()
				return pendingCall{}, false
			case <-tm.C:
			}
			continue
		}
		errs = 0
		if len(calls) == 0 {
			tm := time.NewTimer(400 * time.Millisecond)
			select {
			case <-ctx.Done():
				tm.Stop()
				return pendingCall{}, false
			case <-done:
				tm.Stop()
				return pendingCall{}, false
			case <-tm.C:
			}
			continue
		}
		logf("agent_ack_hit base=%d calls=%d", base, len(calls))
		maxSeq := base
		parsedSeq := false
		for _, call := range calls {
			if meta, ok := call["agent_meta"].(map[string]any); ok {
				if mid, ok := meta["msg_id"].(string); ok {
					if idx := strings.LastIndex(mid, ":"); idx >= 0 {
						if n, err := strconv.Atoi(mid[idx+1:]); err == nil && n >= base {
							if !parsedSeq || n > maxSeq {
								maxSeq = n
								parsedSeq = true
							}
						}
					}
				}
			}
			if p, stop := s.agentHandleCall(ctx, acct, sess, call); stop {
				nextSeq := base + 1
				if parsedSeq {
					nextSeq = maxSeq + 1
				}
				sess.mu.Lock()
				if nextSeq > sess.NextSeq {
					sess.NextSeq = nextSeq
				}
				sess.mu.Unlock()
				return p, true
			}
		}
		nextSeq := base + len(calls)
		if parsedSeq && maxSeq+1 > nextSeq {
			nextSeq = maxSeq + 1
		}
		sess.mu.Lock()
		if nextSeq > sess.NextSeq {
			sess.NextSeq = nextSeq
		}
		sess.mu.Unlock()
	}
}

// forwardAgentWithTools 在工作模式下并行轮询 tool_local 队列：
// 命中 IDE 工具就中断上游流、把工具作为 OpenAI tool_calls 返回给客户端。
// 返回 (httpStatus, retry, errMsg)，不再在出错时回退重发重复请求。
func (s *Server) forwardAgentWithTools(w http.ResponseWriter, r *http.Request, req *doubao.ChatRequest,
	body []byte, acct config.Account, convKey, uk string, opt chatDispatchOpts) (int, bool, string) {

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	logf("agent_enter conv=%s stream=%v", convKey, req.Stream)

	sess := agentGet(convKey)
	if sess == nil || sess.Account != acct.Name {
		// 首次建会话或切号重试时新建隔离的 agentSession，避免把旧账号的 SandboxID / Pending / NextSeq 带到新账号
		sess = &agentSession{Account: acct.Name}
	}
	sess.mu.Lock()
	if sess.AgentID != uk {
		sess.AgentID = uk
		sess.NextSeq = 0
	}
	if m := regexpSandbox.FindSubmatch(body); len(m) > 1 {
		sess.SandboxID = string(m[1])
	}
	hasPending := len(sess.Pending) > 0
	sess.mu.Unlock()

	// 先回填上一轮 IDE 工具结果，服务端才会继续往下跑
	if hasPending {
		results := agentToolMessages(req)
		s.agentUploadResults(ctx, acct, sess, results)
	}
	agentPut(convKey, sess)

	resp, st, retry, errMsg := s.doUpstreamPost(ctx, w, r, body, acct)
	if resp == nil {
		return st, retry, errMsg
	}
	// 先 cancel() 再 Close()，确保提前退出时立即打断底层 HTTP/1.1 Read，避免 Close 阻塞
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()

	// 先启动工具队列轮询，再做带时限与可取消上下文的首包额度窥探：
	// 若上游首步即下发内部工具或 IDE 工具并等待回填，轮询可立刻介入处理/取消预读，不阻塞在写头前。
	var pending pendingCall
	var pmu sync.Mutex
	done := make(chan struct{})
	pollDone := make(chan struct{})
	var stopPollOnce sync.Once
	stopPoll := func(cancelUpstream bool) {
		stopPollOnce.Do(func() {
			close(done)
			cancelPoll()
			if cancelUpstream {
				cancel()
			}
		})
		<-pollDone
	}
	go func() {
		defer close(pollDone)
		if uk == "" || acct.DeviceID == "" {
			return
		}
		if p, ok := s.agentPoll(pollCtx, acct, sess, done); ok {
			pmu.Lock()
			pending = p
			pmu.Unlock()
			cancel() // 打断上游流与预读，交给客户端执行工具
		}
	}()

	streamBody, quotaMsg := peekStreamForQuotaTimed(ctx, resp.Body, s.getAgentPeekTimeout())
	if closer, ok := streamBody.(io.Closer); ok {
		defer closer.Close()
	}
	if quotaMsg != "" && s.applyQuotaDecision(ctx, acct, convKey, quotaMsg) {
		stopPoll(true)
		return http.StatusTooManyRequests, true, fmt.Sprintf("账号 %s 额度已用完（%s）", acct.Name, truncate(quotaMsg, 80))
	}
	if r.Context().Err() != nil {
		stopPoll(true)
		logf("client_gone acct=%s elapsed=%s", acct.Name, time.Since(opt.started).Round(time.Millisecond))
		return 0, false, ""
	}

	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream; charset=utf-8")
	if acct.Name != "" {
		hdr.Set("X-Doubao-Account", acct.Name)
	}
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Connection", "keep-alive")
	hdr.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)

	id := "chatcmpl-" + shortHash(uk+acct.Name)
	created := opt.started.Unix()
	model := opt.displayModel

	stopSink := make(chan struct{})
	defer close(stopSink)

	sk := &sink{ch: make(chan ev, 64), done: stopSink}
	var pumpErr error
	go func() {
		defer close(sk.ch)
		if err := doubao.Pump(streamBody, sk); err != nil && err != io.EOF {
			pumpErr = err
			if ctx.Err() == nil {
				logf("agent_pump_err conv=%s err=%v", convKey, err)
			}
		}
	}()

	hb := time.Duration(s.cfg.Upstream.HeartbeatSeconds) * time.Second
	ticker := time.NewTicker(hb)
	defer ticker.Stop()

	wrote := false
	sawRawText := false
	sawFinish := false
	thinkOpened := false
	maxRunes := maxRunesForTokens(opt.maxTokens)
	usedRunes := 0
	hitMaxTokens := false
	convID := ""
	sectionID := ""
	var emittedText, emittedReason strings.Builder

	applyBudget := func(chunk string) (string, bool) {
		if maxRunes <= 0 {
			usedRunes += utf8.RuneCountInString(chunk)
			return chunk, false
		}
		rem := maxRunes - usedRunes
		if rem <= 0 {
			return "", true
		}
		part, used, cut := takeRunes(chunk, rem)
		usedRunes += used
		return part, cut
	}

	closeThink := func() {
		if thinkOpened {
			thinkOpened = false
			writeOpenAIChunk(w, fl, id, created, model, map[string]any{"content": "\n</think>\n\n"}, nil, nil)
		}
	}
	writeOpenAIChunk(w, fl, id, created, model, map[string]any{"role": "assistant", "content": ""}, nil, nil)

	for !hitMaxTokens {
		select {
		case <-r.Context().Done():
			stopPoll(true)
			logf("client_gone acct=%s elapsed=%s", acct.Name, time.Since(opt.started).Round(time.Millisecond))
			return 0, false, ""
		case <-ticker.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				stopPoll(true)
				return 0, false, ""
			}
			if fl != nil {
				fl.Flush()
			}
		case e, ok := <-sk.ch:
			if !ok {
				goto finish
			}
			switch e.kind {
			case evText:
				if e.text != "" {
					sawRawText = true
				}
				part, cut := applyBudget(e.text)
				if part != "" {
					closeThink()
					wrote = true
					emittedText.WriteString(part)
					writeOpenAIChunk(w, fl, id, created, model, map[string]any{"content": part}, nil, nil)
				}
				if cut {
					hitMaxTokens = true
				}
			case evReason:
				part, cut := applyBudget(e.text)
				if part != "" {
					emittedReason.WriteString(part)
					if opt.thinkTag {
						if !thinkOpened {
							thinkOpened = true
							writeOpenAIChunk(w, fl, id, created, model, map[string]any{"content": "<think>\n"}, nil, nil)
						}
						writeOpenAIChunk(w, fl, id, created, model, map[string]any{"content": part}, nil, nil)
					} else {
						writeOpenAIChunk(w, fl, id, created, model, map[string]any{"reasoning_content": part}, nil, nil)
					}
				}
				if cut {
					hitMaxTokens = true
				}
			case evConv:
				if e.conv != "" {
					convID = e.conv
					sectionID = e.section
					sess.mu.Lock()
					sess.ConvID = e.conv
					sess.mu.Unlock()
				}
			case evFinish:
				sawFinish = true
				if e.brief != "" && !wrote && !sawRawText {
					part, cut := applyBudget(e.brief)
					if part != "" {
						closeThink()
						wrote = true
						emittedText.WriteString(part)
						writeOpenAIChunk(w, fl, id, created, model, map[string]any{"content": part}, nil, nil)
					}
					if cut {
						hitMaxTokens = true
					}
				}
			}
		}
	}

finish:
	if r.Context().Err() != nil {
		stopPoll(true)
		logf("client_gone acct=%s elapsed=%s", acct.Name, time.Since(opt.started).Round(time.Millisecond))
		return 0, false, ""
	}
	stopPoll(hitMaxTokens)
	closeThink()

	pmu.Lock()
	pc := pending
	pmu.Unlock()

	// 上游流异常中断或未收到 SSE_REPLY_END 即关闭（且并非主动截断 max_tokens 或因捕获 IDE 工具调用主动中断）：
	// 在流内发送 OpenAI error 帧并终止，不伪造 finish_reason="stop" 或 data: [DONE]。
	if !hitMaxTokens && pc.ToolCallID == "" && (pumpErr != nil || !sawFinish) {
		errMsg := "上游流未收到结束事件即关闭 (unexpected EOF)"
		if pumpErr != nil {
			errMsg = "上游流式传输中断: " + pumpErr.Error()
		} else {
			logf("pump_eof_without_finish acct=%s proto=openai_agent stream=true", acct.Name)
		}
		errChunk, _ := json.Marshal(map[string]any{
			"error": map[string]any{"message": errMsg, "type": "api_error", "code": "upstream_stream_error"},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", errChunk)
		if fl != nil {
			fl.Flush()
		}
		chars := utf8.RuneCountInString(emittedText.String())
		latMs := int(time.Since(opt.started) / time.Millisecond)
		s.recordUsage(apiKeyFrom(r.Context()), model, chars, http.StatusBadGateway, latMs)
		s.recordRequestLog(RequestLog{Model: model, Account: accountLogFor(r.Context(), acct.Name), Status: http.StatusBadGateway, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path, Error: errMsg})
		return http.StatusBadGateway, false, errMsg
	}

	if convID != "" {
		s.setConv(convKey, convID, sectionID, acct.Name)
	}
	fullText := emittedText.String()
	reasonStr := emittedReason.String()
	chars := utf8.RuneCountInString(fullText)

	pcArgs := ""
	if pc.ToolCallID != "" && !hitMaxTokens {
		pcArgs = pc.Arguments()
		if maxRunes > 0 {
			cost := utf8.RuneCountInString(pc.Name) + utf8.RuneCountInString(pcArgs)
			if usedRunes+cost > maxRunes {
				hitMaxTokens = true
			}
		}
	}

	if pc.ToolCallID != "" && !hitMaxTokens {
		sess.mu.Lock()
		sess.Pending = append(sess.Pending, pc)
		sess.mu.Unlock()
		agentPut(convKey, sess)
		writeOpenAIChunk(w, fl, id, created, model, map[string]any{
			"tool_calls": []any{map[string]any{
				"index": 0, "id": pc.ToolCallID, "type": "function",
				"function": map[string]any{"name": pc.Name, "arguments": pcArgs},
			}},
		}, nil, nil)
		fin := "tool_calls"
		writeOpenAIChunk(w, fl, id, created, model, map[string]any{}, &fin, nil)
		if opt.includeUsage {
			compTok := estimateTokens(fullText + reasonStr + pc.Name + pcArgs)
			writeOpenAIChunk(w, fl, id, created, model, nil, nil, map[string]any{
				"prompt_tokens":     opt.promptTokens,
				"completion_tokens": compTok,
				"total_tokens":      opt.promptTokens + compTok,
			})
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if fl != nil {
			fl.Flush()
		}
		logf("agent_tool_call name=%s id=%s conv=%s", pc.Name, pc.ToolCallID, convKey)
		latMs := int(time.Since(opt.started) / time.Millisecond)
		s.recordUsage(apiKeyFrom(r.Context()), model, chars, http.StatusOK, latMs)
		s.recordRequestLog(RequestLog{Model: model, Account: accountLogFor(r.Context(), acct.Name), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
		return http.StatusOK, false, ""
	}

	if !wrote && fullText == "" && reasonStr == "" && !hitMaxTokens {
		writeOpenAIChunk(w, fl, id, created, model, map[string]any{"content": "(空响应)"}, nil, nil)
	}
	fin := "stop"
	if hitMaxTokens {
		fin = "length"
	}
	writeOpenAIChunk(w, fl, id, created, model, map[string]any{}, &fin, nil)
	if opt.includeUsage {
		compTok := estimateTokens(fullText + reasonStr)
		if hitMaxTokens && opt.maxTokens > 0 {
			if pc.ToolCallID != "" {
				if att := estimateTokens(fullText + reasonStr + pc.Name + pcArgs); att > compTok {
					compTok = att
				}
			}
			if compTok > opt.maxTokens {
				compTok = opt.maxTokens
			}
		}
		writeOpenAIChunk(w, fl, id, created, model, nil, nil, map[string]any{
			"prompt_tokens":     opt.promptTokens,
			"completion_tokens": compTok,
			"total_tokens":      opt.promptTokens + compTok,
		})
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
	if chars == 0 && reasonStr == "" && !hitMaxTokens {
		s.deleteConv(convKey)
	}
	postQuota := false
	if !opt.skipPostQuota && (quotaMsg == "" || strings.TrimSpace(fullText) != quotaMsg) {
		postQuota = s.checkPostStreamQuota(r.Context(), acct.Name, convKey, fullText, reasonStr)
	}
	logf("ok acct=%s model=%s stream=true finish=%s latency=%s chars=%d", acct.Name, model, fin, time.Since(opt.started).Round(time.Millisecond), chars)
	latMs := int(time.Since(opt.started) / time.Millisecond)
	s.recordUsage(apiKeyFrom(r.Context()), model, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: model, Account: accountLogFor(r.Context(), acct.Name), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false, ""
	}
	return http.StatusOK, false, ""
}

// isAbsLike 判断路径是否形如绝对路径（Win 盘符或 / 开头）。
func isAbsLike(p string) bool {
	if strings.HasPrefix(p, "/") {
		return true
	}
	return len(p) >= 3 && p[1] == ':' && (p[2] == '\\' || p[2] == '/')
}
