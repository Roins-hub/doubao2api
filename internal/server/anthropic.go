package server

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
)

// Anthropic Messages API（POST /v1/messages）兼容层：
// 支持流式 / 非流式文本与 thinking 块、max_tokens 输出上限、x-api-key 鉴权及 Anthropic 错误体。
// 说明：目前仅支持文本/思考对话（stop_reason 为 end_turn 或 max_tokens），暂不支持 tool_use。

type anthropicRequest struct {
	Model     string          `json:"model"`
	MaxTokens int             `json:"max_tokens"`
	System    json.RawMessage `json:"system"`
	Messages  []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	Stream   bool `json:"stream"`
	Thinking *struct {
		Type         string `json:"type"` // enabled / disabled
		BudgetTokens int    `json:"budget_tokens"`
	} `json:"thinking"`
	Metadata map[string]any `json:"metadata"`
}

// maxRunesForTokens 按与 estimateTokens 相同的折算比例（1.7 字符/token）计算最大允许字符数，
// 确保截断后的 estimateTokens(output) <= maxTokens。
func maxRunesForTokens(maxTokens int) int {
	if maxTokens <= 0 {
		return 0
	}
	n := int(math.Floor(float64(maxTokens) * 1.7))
	if n < 1 {
		return 1
	}
	return n
}

// takeRunes 按 rune 预算截取字符串前缀，返回 (截取结果, 消耗的 rune 数, 是否发生截断)。
func takeRunes(s string, budget int) (string, int, bool) {
	if budget <= 0 {
		if s == "" {
			return "", 0, false
		}
		return "", 0, true
	}
	n := 0
	for i := range s {
		if n == budget {
			return s[:i], n, true
		}
		n++
	}
	return s, n, false
}

func extractAnthropicText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var blocks []struct {
		Type    string          `json:"type"`
		Text    string          `json:"text"`
		Content json.RawMessage `json:"content"`
	}
	if json.Unmarshal(raw, &blocks) == nil {
		var b strings.Builder
		for _, blk := range blocks {
			switch blk.Type {
			case "text":
				if blk.Text != "" {
					if b.Len() > 0 {
						b.WriteString("\n")
					}
					b.WriteString(blk.Text)
				}
			case "tool_result":
				if t := extractAnthropicText(blk.Content); t != "" {
					if b.Len() > 0 {
						b.WriteString("\n")
					}
					b.WriteString(t)
				}
			}
		}
		return b.String()
	}
	return ""
}

func writeAnthropicErr(w http.ResponseWriter, status int, msg string) {
	errType := "api_error"
	switch status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		errType = "invalid_request_error"
	case http.StatusUnauthorized:
		errType = "authentication_error"
	case http.StatusForbidden:
		errType = "permission_error"
	case http.StatusNotFound:
		errType = "not_found_error"
	case http.StatusTooManyRequests:
		errType = "rate_limit_error"
	case http.StatusServiceUnavailable:
		errType = "overloaded_error"
	}
	writeJSON(w, status, map[string]any{
		"type":  "error",
		"error": map[string]any{"type": errType, "message": msg},
	})
}

func writeAnthropicEvent(w http.ResponseWriter, fl http.Flusher, event string, data any) {
	b, _ := json.Marshal(data)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
	if fl != nil {
		fl.Flush()
	}
}

func (s *Server) anthropicMessages(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	var areq anthropicRequest
	if err := json.Unmarshal(raw, &areq); err != nil {
		writeAnthropicErr(w, http.StatusBadRequest, "请求体不是合法 JSON: "+err.Error())
		return
	}
	if len(areq.Messages) == 0 {
		writeAnthropicErr(w, http.StatusBadRequest, "messages 不能为空")
		return
	}
	if areq.MaxTokens < 0 {
		writeAnthropicErr(w, http.StatusBadRequest, "max_tokens 不能为负数")
		return
	}

	mod := s.parseModelModifiers(areq.Model)
	if !s.modelEnabled(mod.baseModel) {
		writeAnthropicErr(w, http.StatusNotFound, "模型已停用: "+mod.displayModel)
		return
	}

	var msgs []doubao.Msg
	if sys := strings.TrimSpace(extractAnthropicText(areq.System)); sys != "" {
		b, _ := json.Marshal(sys)
		msgs = append(msgs, doubao.Msg{Role: "system", Content: b})
	}
	for _, m := range areq.Messages {
		text := extractAnthropicText(m.Content)
		if text == "" {
			continue
		}
		b, _ := json.Marshal(text)
		msgs = append(msgs, doubao.Msg{Role: m.Role, Content: b})
	}
	if len(msgs) == 0 {
		writeAnthropicErr(w, http.StatusBadRequest, "缺少可用文本消息")
		return
	}

	effort := mod.effortOverride
	if areq.Thinking != nil {
		switch strings.ToLower(areq.Thinking.Type) {
		case "disabled":
			effort = "0"
		case "enabled":
			switch {
			case areq.Thinking.BudgetTokens > 0 && areq.Thinking.BudgetTokens <= 2048:
				effort = "2"
			case areq.Thinking.BudgetTokens > 0 && areq.Thinking.BudgetTokens <= 8192:
				effort = "3"
			default:
				effort = "4"
			}
		}
	}
	effort = effortOr(effort, s.cfg.WorkMode.ReasoningEffort)

	creq := doubao.ChatRequest{
		Model:     mod.displayModel,
		Messages:  msgs,
		Stream:    areq.Stream,
		MaxTokens: areq.MaxTokens,
		Metadata:  areq.Metadata,
	}
	if areq.Metadata != nil {
		if uid, ok := areq.Metadata["user_id"].(string); ok {
			creq.User = uid
		}
	}

	opt := chatDispatchOpts{
		displayModel: mod.displayModel,
		baseModel:    mod.baseModel,
		effort:       effort,
		maxTokens:    areq.MaxTokens,
		promptTokens: estimatePromptTokens(msgs),
		started:      started,
	}
	opt.emit = func(w http.ResponseWriter, r *http.Request, body io.Reader, convKey string, acct config.Account) (int, bool) {
		if areq.Stream {
			return s.anthropicStreamOut(w, r, body, convKey, acct.Name, opt)
		}
		return s.anthropicWholeOut(w, r, body, convKey, acct.Name, opt)
	}
	s.dispatchChat(w, r, &creq, raw, opt)
}

func (s *Server) anthropicStreamOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey, acct string, opt chatDispatchOpts) (int, bool) {
	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream; charset=utf-8")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Connection", "keep-alive")
	hdr.Set("X-Accel-Buffering", "no")
	fl, _ := w.(http.Flusher)
	w.WriteHeader(http.StatusOK)

	stopSink := make(chan struct{})
	defer close(stopSink)

	sk := &sink{ch: make(chan ev, 64), done: stopSink}
	var pumpErr error
	go func() {
		defer close(sk.ch)
		if err := doubao.Pump(body, sk); err != nil && err != io.EOF {
			pumpErr = err
			logf("pump_error acct=%s proto=anthropic err=%v", acct, err)
		}
	}()

	msgID := "msg_" + shortHash(convKey+newUUID())
	writeAnthropicEvent(w, fl, "message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id": msgID, "type": "message", "role": "assistant", "model": opt.displayModel,
			"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
			"usage": map[string]any{"input_tokens": opt.promptTokens, "output_tokens": 0},
		},
	})

	hb := time.Duration(s.cfg.Upstream.HeartbeatSeconds) * time.Second
	ticker := time.NewTicker(hb)
	defer ticker.Stop()

	curType := ""
	curIdx := -1
	wrote := false
	sawFinish := false
	maxRunes := maxRunesForTokens(opt.maxTokens)
	usedRunes := 0
	var emittedText, emittedReason strings.Builder
	hitMaxTokens := false

	closeBlock := func() {
		if curType != "" {
			writeAnthropicEvent(w, fl, "content_block_stop", map[string]any{
				"type": "content_block_stop", "index": curIdx,
			})
			curType = ""
		}
	}
	openBlock := func(kind string) {
		if curType == kind {
			return
		}
		closeBlock()
		curIdx++
		curType = kind
		if kind == "thinking" {
			writeAnthropicEvent(w, fl, "content_block_start", map[string]any{
				"type": "content_block_start", "index": curIdx,
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
			})
		} else {
			writeAnthropicEvent(w, fl, "content_block_start", map[string]any{
				"type": "content_block_start", "index": curIdx,
				"content_block": map[string]any{"type": "text", "text": ""},
			})
		}
	}

	// applyBudget 按 max_tokens 预算截断当前片段；触及上限时返回 (片段, true)。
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

	for !hitMaxTokens {
		select {
		case <-r.Context().Done():
			logf("client_gone acct=%s proto=anthropic elapsed=%s", acct, time.Since(opt.started).Round(time.Millisecond))
			return 0, false
		case <-ticker.C:
			writeAnthropicEvent(w, fl, "ping", map[string]any{"type": "ping"})
		case e, ok := <-sk.ch:
			if !ok {
				// 上游中途断流或未收到 SSE_REPLY_END 即 EOF：明确在流内下发 Anthropic error 事件，不误报 end_turn / message_stop
				if pumpErr != nil || !sawFinish {
					errMsg := "上游流未收到结束事件即关闭 (unexpected EOF)"
					if pumpErr != nil {
						errMsg = "上游流中断: " + pumpErr.Error()
					} else {
						logf("pump_eof_without_finish acct=%s proto=anthropic stream=true", acct)
					}
					writeAnthropicEvent(w, fl, "error", map[string]any{
						"type":  "error",
						"error": map[string]any{"type": "api_error", "message": errMsg},
					})
					chars := utf8.RuneCountInString(emittedText.String())
					s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusBadGateway, int(time.Since(opt.started)/time.Millisecond))
					return http.StatusBadGateway, false
				}
				goto finish
			}
			switch e.kind {
			case evReason:
				part, cut := applyBudget(e.text)
				if part != "" {
					openBlock("thinking")
					emittedReason.WriteString(part)
					writeAnthropicEvent(w, fl, "content_block_delta", map[string]any{
						"type": "content_block_delta", "index": curIdx,
						"delta": map[string]any{"type": "thinking_delta", "thinking": part},
					})
				}
				if cut {
					hitMaxTokens = true
				}
			case evText:
				part, cut := applyBudget(e.text)
				if part != "" {
					openBlock("text")
					wrote = true
					emittedText.WriteString(part)
					writeAnthropicEvent(w, fl, "content_block_delta", map[string]any{
						"type": "content_block_delta", "index": curIdx,
						"delta": map[string]any{"type": "text_delta", "text": part},
					})
				}
				if cut {
					hitMaxTokens = true
				}
			case evConv:
				s.setConv(convKey, e.conv, e.section, acct)
			case evFinish:
				sawFinish = true
				if e.brief != "" && !wrote && emittedText.Len() == 0 {
					part, cut := applyBudget(e.brief)
					if part != "" {
						openBlock("text")
						wrote = true
						emittedText.WriteString(part)
						writeAnthropicEvent(w, fl, "content_block_delta", map[string]any{
							"type": "content_block_delta", "index": curIdx,
							"delta": map[string]any{"type": "text_delta", "text": part},
						})
					}
					if cut {
						hitMaxTokens = true
					}
				}
			}
		}
	}

finish:
	if !wrote && emittedText.Len() == 0 && emittedReason.Len() == 0 {
		openBlock("text")
		writeAnthropicEvent(w, fl, "content_block_delta", map[string]any{
			"type": "content_block_delta", "index": curIdx,
			"delta": map[string]any{"type": "text_delta", "text": "(空响应)"},
		})
	}
	closeBlock()
	stopReason := "end_turn"
	if hitMaxTokens {
		stopReason = "max_tokens"
	}
	outTok := estimateTokens(emittedText.String() + emittedReason.String())
	if opt.maxTokens > 0 && outTok > opt.maxTokens {
		outTok = opt.maxTokens
	}
	writeAnthropicEvent(w, fl, "message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": stopReason, "stop_sequence": nil},
		"usage": map[string]any{"output_tokens": outTok},
	})
	writeAnthropicEvent(w, fl, "message_stop", map[string]any{"type": "message_stop"})

	chars := utf8.RuneCountInString(emittedText.String())
	logf("ok acct=%s model=%s proto=anthropic stream=true stop=%s latency=%s chars=%d", acct, opt.displayModel, stopReason, time.Since(opt.started).Round(time.Millisecond), chars)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, int(time.Since(opt.started)/time.Millisecond))
	return http.StatusOK, false
}

func (s *Server) anthropicWholeOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey, acct string, opt chatDispatchOpts) (int, bool) {
	sk := &sink{ch: make(chan ev, 256)}
	var briefFallback string
	sawFinish := false
	done := make(chan struct{})
	go func() {
		for e := range sk.ch {
			switch e.kind {
			case evConv:
				s.setConv(convKey, e.conv, e.section, acct)
			case evFinish:
				sawFinish = true
				if e.brief != "" && briefFallback == "" {
					briefFallback = e.brief
				}
			}
		}
		close(done)
	}()
	err := doubao.Pump(body, sk)
	close(sk.ch)
	<-done
	if err != nil && err != io.EOF {
		writeAnthropicErr(w, http.StatusBadGateway, "上游流读取失败: "+err.Error())
		return http.StatusBadGateway, false
	}
	if !sawFinish {
		logf("pump_eof_without_finish acct=%s proto=anthropic stream=false", acct)
		writeAnthropicErr(w, http.StatusBadGateway, "上游流未收到结束事件即关闭 (unexpected EOF)")
		return http.StatusBadGateway, false
	}
	text := sk.final.String()
	if text == "" {
		text = briefFallback
	}
	reasoning := sk.reason.String()
	if text == "" && reasoning == "" {
		writeAnthropicErr(w, http.StatusBadGateway, "上游没有返回内容")
		return http.StatusBadGateway, false
	}

	stopReason := "end_turn"
	if maxRunes := maxRunesForTokens(opt.maxTokens); maxRunes > 0 {
		rem := maxRunes
		rPart, rUsed, rCut := takeRunes(reasoning, rem)
		reasoning = rPart
		rem -= rUsed
		if rCut {
			text = ""
			stopReason = "max_tokens"
		} else {
			tPart, _, tCut := takeRunes(text, rem)
			text = tPart
			if tCut {
				stopReason = "max_tokens"
			}
		}
	}

	content := make([]map[string]any, 0, 2)
	if reasoning != "" {
		content = append(content, map[string]any{"type": "thinking", "thinking": reasoning})
	}
	if text != "" {
		content = append(content, map[string]any{"type": "text", "text": text})
	}
	outTok := estimateTokens(text + reasoning)
	if opt.maxTokens > 0 && outTok > opt.maxTokens {
		outTok = opt.maxTokens
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id":            "msg_" + shortHash(convKey+newUUID()),
		"type":          "message",
		"role":          "assistant",
		"model":         opt.displayModel,
		"content":       content,
		"stop_reason":   stopReason,
		"stop_sequence": nil,
		"usage": map[string]any{
			"input_tokens":  opt.promptTokens,
			"output_tokens": outTok,
		},
	})
	chars := utf8.RuneCountInString(text)
	logf("ok acct=%s model=%s proto=anthropic stream=false stop=%s latency=%s chars=%d", acct, opt.displayModel, stopReason, time.Since(opt.started).Round(time.Millisecond), chars)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, int(time.Since(opt.started)/time.Millisecond))
	return http.StatusOK, false
}
