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
// 支持流式 / 非流式文本、thinking 与 tool_use 块、max_tokens 输出上限、x-api-key 鉴权及 Anthropic 错误体。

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
	Tools    []struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"input_schema"`
	} `json:"tools,omitempty"`
	ToolChoice json.RawMessage `json:"tool_choice,omitempty"`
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

	snap := s.modelsSnapshot()
	mod := snap.ParseModelModifiers(areq.Model, s.cfg.ReasoningMode)
	if !snap.ModelEnabled(mod.baseModel) {
		writeAnthropicErr(w, http.StatusNotFound, "模型已停用: "+mod.displayModel)
		return
	}

	var msgs []doubao.Msg
	if sys := strings.TrimSpace(extractAnthropicText(areq.System)); sys != "" {
		b, _ := json.Marshal(sys)
		msgs = append(msgs, doubao.Msg{Role: "system", Content: b})
	}
	for _, m := range areq.Messages {
		text, imgs := extractAnthropicParts(m.Content)
		if text == "" && len(imgs) == 0 {
			continue
		}
		if len(imgs) == 0 {
			b, _ := json.Marshal(text)
			msgs = append(msgs, doubao.Msg{Role: m.Role, Content: b})
			continue
		}
		parts := make([]any, 0, len(imgs)+1)
		if text != "" {
			parts = append(parts, map[string]any{"type": "text", "text": text})
		}
		for _, img := range imgs {
			parts = append(parts, img)
		}
		b, _ := json.Marshal(parts)
		msgs = append(msgs, doubao.Msg{Role: m.Role, Content: b})
	}
	if len(msgs) == 0 {
		writeAnthropicErr(w, http.StatusBadRequest, "缺少可用消息内容")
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
				effort = "3"
			case areq.Thinking.BudgetTokens > 0 && areq.Thinking.BudgetTokens <= 8192:
				effort = "5"
			default:
				effort = "7"
			}
		}
	}
	effort = snap.ResolveEffort(mod.baseModel, snap.ResolveModel(mod.baseModel), effort, s.cfg.WorkMode.ReasoningEffort)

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

	var aTools []doubao.ToolDef
	for _, t := range areq.Tools {
		if strings.TrimSpace(t.Name) != "" {
			aTools = append(aTools, doubao.ToolDef{
				Name:        strings.TrimSpace(t.Name),
				Description: strings.TrimSpace(t.Description),
				Parameters:  t.InputSchema,
			})
		}
	}
	opt := chatDispatchOpts{
		displayModel: mod.displayModel,
		baseModel:    mod.baseModel,
		effort:       effort,
		maxTokens:    areq.MaxTokens,
		promptTokens: estimatePromptTokens(msgs),
		tools:        aTools,
		toolChoice:   doubao.ParseToolChoice(areq.ToolChoice),
		started:      started,
		snap:         snap,
	}
	opt.emit = func(w http.ResponseWriter, r *http.Request, body io.Reader, convKey string, acct config.Account, curOpt chatDispatchOpts) (int, bool) {
		if areq.Stream {
			return s.anthropicStreamOut(w, r, body, convKey, acct.Name, curOpt)
		}
		return s.anthropicWholeOut(w, r, body, convKey, acct.Name, curOpt)
	}
	s.dispatchChat(w, r, &creq, raw, opt)
}

func (s *Server) anthropicStreamOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey, acct string, opt chatDispatchOpts) (int, bool) {
	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream; charset=utf-8")
	if acct != "" {
		hdr.Set("X-Doubao-Account", acct)
	}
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
	sawRawText := false
	sawFinish := false
	maxRunes := maxRunesForTokens(opt.maxTokens)
	usedRunes := 0
	var emittedText, emittedReason strings.Builder
	var toolFilter *doubao.ToolStreamFilter
	if len(opt.tools) > 0 && opt.toolChoice != "none" {
		toolFilter = doubao.NewToolStreamFilter(opt.tools, "toolu_")
	}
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
					latMs := int(time.Since(opt.started) / time.Millisecond)
					s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusBadGateway, latMs)
					s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusBadGateway, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path, Error: errMsg})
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
				if e.text != "" {
					sawRawText = true
				}
				rawTxt := e.text
				if toolFilter != nil {
					rawTxt = toolFilter.Feed(rawTxt)
				}
				part, cut := applyBudget(rawTxt)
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
				if e.brief != "" && !wrote && !sawRawText && emittedText.Len() == 0 {
					rawTxt := e.brief
					if toolFilter != nil {
						rawTxt = toolFilter.Feed(rawTxt)
					}
					part, cut := applyBudget(rawTxt)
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
	var rawToolCalls []doubao.ParsedToolCall
	var toolCalls []doubao.ParsedToolCall
	if toolFilter != nil && !hitMaxTokens {
		rem, calls := toolFilter.Flush()
		if rem != "" {
			part, cut := applyBudget(rem)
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
		rawToolCalls = calls
		if hitMaxTokens {
			toolCalls = nil
		} else {
			var tcCut bool
			toolCalls, usedRunes, tcCut = filterToolCallsByBudget(calls, maxRunes, usedRunes)
			if tcCut {
				hitMaxTokens = true
			}
		}
	}
	if !wrote && len(toolCalls) == 0 && emittedText.Len() == 0 && emittedReason.Len() == 0 && !hitMaxTokens {
		openBlock("text")
		writeAnthropicEvent(w, fl, "content_block_delta", map[string]any{
			"type": "content_block_delta", "index": curIdx,
			"delta": map[string]any{"type": "text_delta", "text": "(空响应)"},
		})
	}
	closeBlock()
	for _, tc := range toolCalls {
		curIdx++
		writeAnthropicEvent(w, fl, "content_block_start", map[string]any{
			"type":  "content_block_start",
			"index": curIdx,
			"content_block": map[string]any{
				"type":  "tool_use",
				"id":    tc.ID,
				"name":  tc.Name,
				"input": map[string]any{},
			},
		})
		writeAnthropicEvent(w, fl, "content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": curIdx,
			"delta": map[string]any{
				"type":         "input_json_delta",
				"partial_json": string(tc.Arguments),
			},
		})
		writeAnthropicEvent(w, fl, "content_block_stop", map[string]any{
			"type": "content_block_stop", "index": curIdx,
		})
	}
	stopReason := "end_turn"
	if hitMaxTokens {
		stopReason = "max_tokens"
	} else if len(toolCalls) > 0 {
		stopReason = "tool_use"
	}
	outTok := estimateTokens(emittedText.String() + emittedReason.String() + toolCallsPayloadText(toolCalls))
	if hitMaxTokens && opt.maxTokens > 0 {
		if att := estimateTokens(emittedText.String() + emittedReason.String() + toolCallsPayloadText(rawToolCalls)); att > outTok {
			outTok = att
		}
		if outTok > opt.maxTokens {
			outTok = opt.maxTokens
		}
	}
	writeAnthropicEvent(w, fl, "message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": stopReason, "stop_sequence": nil},
		"usage": map[string]any{"output_tokens": outTok},
	})
	writeAnthropicEvent(w, fl, "message_stop", map[string]any{"type": "message_stop"})

	chars := utf8.RuneCountInString(emittedText.String())
	if chars == 0 && len(toolCalls) == 0 && !hitMaxTokens {
		s.deleteConv(convKey)
	}
	postQuota := false
	if !opt.skipPostQuota {
		postQuota = s.checkPostStreamQuota(r.Context(), acct, convKey, emittedText.String(), emittedReason.String())
	}
	logf("ok acct=%s model=%s proto=anthropic stream=true stop=%s latency=%s chars=%d", acct, opt.displayModel, stopReason, time.Since(opt.started).Round(time.Millisecond), chars)
	latMs := int(time.Since(opt.started) / time.Millisecond)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false
	}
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
	rawText := sk.final.String()
	if rawText == "" {
		rawText = briefFallback
	}
	rawReason := sk.reason.String()
	if rawText == "" && rawReason == "" {
		writeAnthropicErr(w, http.StatusBadGateway, "上游没有返回内容")
		return http.StatusBadGateway, false
	}

	text := rawText
	var rawCalls []doubao.ParsedToolCall
	if len(opt.tools) > 0 && opt.toolChoice != "none" {
		text, rawCalls = doubao.ExtractToolCalls(text, opt.tools, "toolu_")
	}
	extractedText := text
	reasoning := rawReason
	toolCalls := rawCalls

	stopReason := "end_turn"
	if maxRunes := maxRunesForTokens(opt.maxTokens); maxRunes > 0 {
		rem := maxRunes
		rPart, rUsed, rCut := takeRunes(reasoning, rem)
		reasoning = rPart
		rem -= rUsed
		if rCut {
			text = ""
			toolCalls = nil
			stopReason = "max_tokens"
		} else {
			tPart, tUsed, tCut := takeRunes(text, rem)
			text = tPart
			rem -= tUsed
			if tCut {
				toolCalls = nil
				stopReason = "max_tokens"
			} else if len(rawCalls) > 0 {
				var tcCut bool
				toolCalls, _, tcCut = filterToolCallsByBudget(rawCalls, maxRunes, maxRunes-rem)
				if tcCut {
					stopReason = "max_tokens"
				}
			}
		}
	}

	content := make([]map[string]any, 0, 2+len(toolCalls))
	if reasoning != "" {
		content = append(content, map[string]any{"type": "thinking", "thinking": reasoning})
	}
	if text != "" {
		content = append(content, map[string]any{"type": "text", "text": text})
	}
	for _, tc := range toolCalls {
		var inp map[string]any
		if json.Unmarshal(tc.Arguments, &inp) != nil || inp == nil {
			inp = map[string]any{}
		}
		content = append(content, map[string]any{
			"type":  "tool_use",
			"id":    tc.ID,
			"name":  tc.Name,
			"input": inp,
		})
	}
	if stopReason != "max_tokens" && len(toolCalls) > 0 {
		stopReason = "tool_use"
	}
	outTok := estimateTokens(text + reasoning + toolCallsPayloadText(toolCalls))
	if stopReason == "max_tokens" && opt.maxTokens > 0 {
		if att := estimateTokens(extractedText + rawReason + toolCallsPayloadText(rawCalls)); att > outTok {
			outTok = att
		}
		if outTok > opt.maxTokens {
			outTok = opt.maxTokens
		}
	}
	if acct != "" {
		w.Header().Set("X-Doubao-Account", acct)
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
	postQuota := false
	if !opt.skipPostQuota {
		postQuota = s.checkPostStreamQuota(r.Context(), acct, convKey, rawText, rawReason)
	}
	logf("ok acct=%s model=%s proto=anthropic stream=false stop=%s latency=%s chars=%d", acct, opt.displayModel, stopReason, time.Since(opt.started).Round(time.Millisecond), chars)
	latMs := int(time.Since(opt.started) / time.Millisecond)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false
	}
	return http.StatusOK, false
}

func extractAnthropicParts(raw json.RawMessage) (string, []map[string]any) {
	if len(raw) == 0 {
		return "", nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, nil
	}
	var blocks []struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Input     json.RawMessage `json:"input"`
		ToolUseID string          `json:"tool_use_id"`
		IsError   bool            `json:"is_error"`
		Content   json.RawMessage `json:"content"`
		Source    *struct {
			Type      string `json:"type"`
			MediaType string `json:"media_type"`
			Data      string `json:"data"`
			URL       string `json:"url"`
		} `json:"source"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return "", nil
	}
	var b strings.Builder
	var imgs []map[string]any
	for _, blk := range blocks {
		switch blk.Type {
		case "text":
			if blk.Text != "" {
				if b.Len() > 0 {
					b.WriteString("\n")
				}
				b.WriteString(blk.Text)
			}
		case "image":
			if blk.Source != nil {
				switch strings.ToLower(strings.TrimSpace(blk.Source.Type)) {
				case "base64":
					if strings.TrimSpace(blk.Source.Data) != "" {
						mt := strings.TrimSpace(blk.Source.MediaType)
						if mt == "" {
							mt = "image/png"
						}
						imgs = append(imgs, map[string]any{
							"type": "image",
							"source": map[string]any{
								"type":       "base64",
								"media_type": mt,
								"data":       blk.Source.Data,
							},
						})
					}
				case "url":
					if strings.TrimSpace(blk.Source.URL) != "" {
						imgs = append(imgs, map[string]any{
							"type":      "image_url",
							"image_url": map[string]any{"url": blk.Source.URL},
						})
					}
				}
			}
		case "tool_use":
			if strings.TrimSpace(blk.Name) != "" {
				if b.Len() > 0 {
					b.WriteString("\n")
				}
				args := strings.TrimSpace(string(blk.Input))
				if args == "" {
					args = "{}"
				}
				nb, _ := json.Marshal(blk.Name)
				b.WriteString(doubao.ToolCallOpenTag + `{"name":` + string(nb) + `,"arguments":` + args + `}` + doubao.ToolCallCloseTag)
			}
		case "tool_result":
			t, subImgs := extractAnthropicParts(blk.Content)
			if b.Len() > 0 {
				b.WriteString("\n")
			}
			hdr := "[工具返回"
			if blk.ToolUseID != "" {
				hdr += " id=" + blk.ToolUseID
			}
			if blk.IsError {
				hdr += " error=true"
			}
			hdr += "]\n"
			if t == "" && len(subImgs) == 0 {
				t = "(empty)"
			}
			b.WriteString(hdr + t)
			if len(subImgs) > 0 {
				imgs = append(imgs, subImgs...)
			}
		}
	}
	return b.String(), imgs
}
