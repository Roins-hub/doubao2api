package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
)

// OpenAI Responses API（POST /v1/responses 与 POST /responses）兼容层：
// 支持 Codex CLI / sub2api 自适应 /responses 检测、流式 SSE（含 response.completed）、非流式、instructions、reasoning.effort 及 input_image 看图。

type responsesRequest struct {
	Model           string          `json:"model"`
	Instructions    string          `json:"instructions"`
	Input           json.RawMessage `json:"input"`
	Stream          bool            `json:"stream"`
	MaxOutputTokens int             `json:"max_output_tokens"`
	User            string          `json:"user"`
	Metadata        map[string]any  `json:"metadata"`
	Reasoning       *struct {
		Effort string `json:"effort"`
	} `json:"reasoning"`
	Tools      []doubao.OpenAITool `json:"tools,omitempty"`
	ToolChoice json.RawMessage     `json:"tool_choice,omitempty"`
}

func parseResponsesInput(instructions string, raw json.RawMessage) ([]doubao.Msg, error) {
	var msgs []doubao.Msg
	if sys := strings.TrimSpace(instructions); sys != "" {
		b, _ := json.Marshal(sys)
		msgs = append(msgs, doubao.Msg{Role: "system", Content: b})
	}
	if len(raw) == 0 {
		return msgs, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if strings.TrimSpace(s) != "" {
			b, _ := json.Marshal(s)
			msgs = append(msgs, doubao.Msg{Role: "user", Content: b})
		}
		return msgs, nil
	}
	var items []struct {
		Type      string          `json:"type"`
		Role      string          `json:"role"`
		Content   json.RawMessage `json:"content"`
		Text      string          `json:"text"`
		Output    json.RawMessage `json:"output"`
		CallID    string          `json:"call_id"`
		Name      string          `json:"name"`
		Arguments string          `json:"arguments"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("input 必须是字符串或消息数组: %w", err)
	}
	for _, it := range items {
		itType := strings.ToLower(strings.TrimSpace(it.Type))
		if itType == "function_call" && strings.TrimSpace(it.Name) != "" {
			args := strings.TrimSpace(it.Arguments)
			if args == "" {
				args = "{}"
			}
			nb, _ := json.Marshal(it.Name)
			callTxt := doubao.ToolCallOpenTag + `{"name":` + string(nb) + `,"arguments":` + args + `}` + doubao.ToolCallCloseTag
			b, _ := json.Marshal(callTxt)
			msgs = append(msgs, doubao.Msg{Role: "assistant", Content: b})
			continue
		}
		if itType == "function_call_output" {
			var outStr string
			if json.Unmarshal(it.Output, &outStr) == nil {
				b, _ := json.Marshal(outStr)
				msgs = append(msgs, doubao.Msg{Role: "tool", Name: it.Name, ToolCallID: it.CallID, Content: b})
				continue
			}
			var parts []map[string]any
			if json.Unmarshal(it.Output, &parts) == nil && len(parts) > 0 {
				norm := make([]any, 0, len(parts))
				for _, p := range parts {
					pt, _ := p["type"].(string)
					switch strings.ToLower(strings.TrimSpace(pt)) {
					case "input_text", "output_text", "text":
						if t, _ := p["text"].(string); t != "" {
							norm = append(norm, map[string]any{"type": "text", "text": t})
						}
					case "input_image", "image_url":
						if iu, ok := p["image_url"]; ok && iu != nil {
							norm = append(norm, map[string]any{"type": "image_url", "image_url": iu})
						}
					}
				}
				if len(norm) > 0 {
					b, _ := json.Marshal(norm)
					msgs = append(msgs, doubao.Msg{Role: "tool", Name: it.Name, ToolCallID: it.CallID, Content: b})
					continue
				}
			}
			outStr = strings.TrimSpace(string(it.Output))
			b, _ := json.Marshal(outStr)
			msgs = append(msgs, doubao.Msg{Role: "tool", Name: it.Name, ToolCallID: it.CallID, Content: b})
			continue
		}
		role := strings.ToLower(strings.TrimSpace(it.Role))
		if role == "" {
			role = "user"
		}
		if role == "developer" {
			role = "system"
		}
		if len(it.Content) == 0 && len(it.Output) > 0 {
			it.Content = it.Output
		}
		if len(it.Content) == 0 && strings.TrimSpace(it.Text) != "" {
			b, _ := json.Marshal(it.Text)
			msgs = append(msgs, doubao.Msg{Role: role, Content: b})
			continue
		}
		var cs string
		if json.Unmarshal(it.Content, &cs) == nil {
			if cs != "" {
				b, _ := json.Marshal(cs)
				msgs = append(msgs, doubao.Msg{Role: role, Content: b})
			}
			continue
		}
		var parts []map[string]any
		if json.Unmarshal(it.Content, &parts) == nil && len(parts) > 0 {
			norm := make([]any, 0, len(parts))
			for _, p := range parts {
				pt, _ := p["type"].(string)
				switch strings.ToLower(strings.TrimSpace(pt)) {
				case "input_text", "output_text", "text":
					if t, _ := p["text"].(string); t != "" {
						norm = append(norm, map[string]any{"type": "text", "text": t})
					}
				case "input_image", "image_url":
					if iu, ok := p["image_url"]; ok && iu != nil {
						norm = append(norm, map[string]any{"type": "image_url", "image_url": iu})
					}
				}
			}
			if len(norm) > 0 {
				b, _ := json.Marshal(norm)
				msgs = append(msgs, doubao.Msg{Role: role, Content: b})
			}
		}
	}
	return msgs, nil
}

func writeResponsesEvent(w http.ResponseWriter, fl http.Flusher, event string, data any) {
	b, _ := json.Marshal(data)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
	if fl != nil {
		fl.Flush()
	}
}

func (s *Server) openaiResponses(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	var rreq responsesRequest
	if err := json.Unmarshal(raw, &rreq); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON: "+err.Error(), "bad_json", "invalid_request_error")
		return
	}
	if rreq.MaxOutputTokens < 0 {
		writeErr(w, http.StatusBadRequest, "max_output_tokens 不能为负数", "bad_request", "invalid_request_error")
		return
	}
	snap := s.modelsSnapshot()
	mod := snap.ParseModelModifiers(rreq.Model, s.cfg.ReasoningMode)
	if !snap.ModelEnabled(mod.baseModel) {
		writeErr(w, http.StatusNotFound, "模型已停用: "+mod.displayModel, "model_disabled", "invalid_request_error")
		return
	}
	msgs, err := parseResponsesInput(rreq.Instructions, rreq.Input)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error(), "bad_input", "invalid_request_error")
		return
	}
	if len(msgs) == 0 {
		writeErr(w, http.StatusBadRequest, "input 不能为空", "bad_input", "invalid_request_error")
		return
	}

	effort := ""
	if rreq.Reasoning != nil {
		effort = normalizeEffort(rreq.Reasoning.Effort)
	}
	if effort == "" {
		effort = mod.effortOverride
	}
	effort = snap.ResolveEffort(mod.baseModel, snap.ResolveModel(mod.baseModel), effort, s.cfg.WorkMode.ReasoningEffort)

	creq := doubao.ChatRequest{
		Model:     mod.displayModel,
		Messages:  msgs,
		Stream:    rreq.Stream,
		MaxTokens: rreq.MaxOutputTokens,
		User:      rreq.User,
		Metadata:  rreq.Metadata,
	}
	opt := chatDispatchOpts{
		displayModel: mod.displayModel,
		baseModel:    mod.baseModel,
		effort:       effort,
		maxTokens:    rreq.MaxOutputTokens,
		promptTokens: estimatePromptTokens(msgs),
		tools:        doubao.ConvertOpenAITools(rreq.Tools),
		toolChoice:   doubao.ParseToolChoice(rreq.ToolChoice),
		started:      started,
		snap:         snap,
	}
	opt.emit = func(w http.ResponseWriter, r *http.Request, body io.Reader, convKey string, acct config.Account, curOpt chatDispatchOpts) (int, bool) {
		if rreq.Stream {
			return s.responsesStreamOut(w, r, body, convKey, acct.Name, curOpt)
		}
		return s.responsesWholeOut(w, r, body, convKey, acct.Name, curOpt)
	}
	s.dispatchChat(w, r, &creq, raw, opt)
}

func toolCallRunes(tc doubao.ParsedToolCall) int {
	return utf8.RuneCountInString(tc.Name) + utf8.RuneCountInString(string(tc.Arguments))
}

func toolCallsPayloadText(calls []doubao.ParsedToolCall) string {
	var b strings.Builder
	for _, tc := range calls {
		b.WriteString(tc.Name)
		b.Write(tc.Arguments)
	}
	return b.String()
}

// filterToolCallsByBudget 按剩余 rune 预算筛选可完整下发的工具调用，
// 超限时停止继续下发（避免发出超额或截断的不完整可执行工具调用）并标记 truncated=true。
func filterToolCallsByBudget(calls []doubao.ParsedToolCall, maxRunes, usedRunes int) ([]doubao.ParsedToolCall, int, bool) {
	if maxRunes <= 0 || len(calls) == 0 {
		for _, tc := range calls {
			usedRunes += toolCallRunes(tc)
		}
		return calls, usedRunes, false
	}
	kept := make([]doubao.ParsedToolCall, 0, len(calls))
	for _, tc := range calls {
		cost := toolCallRunes(tc)
		if usedRunes+cost > maxRunes {
			return kept, usedRunes, true
		}
		usedRunes += cost
		kept = append(kept, tc)
	}
	return kept, usedRunes, false
}

func buildResponseObject(respID, model, status string, createdAt int64, reasonID, reasonText, reasonStatus, itemID, text string, inTok, outTok, reasonTok int, calls ...doubao.ParsedToolCall) map[string]any {
	output := []any{}
	if reasonID != "" && reasonText != "" {
		rs := reasonStatus
		if rs == "" {
			rs = "completed"
		}
		output = append(output, map[string]any{
			"id":     reasonID,
			"type":   "reasoning",
			"status": rs,
			"summary": []any{
				map[string]any{"type": "summary_text", "text": reasonText},
			},
		})
	}
	if itemID != "" {
		itemStatus := "in_progress"
		if status == "completed" || status == "incomplete" {
			itemStatus = status
		}
		output = append(output, map[string]any{
			"id":     itemID,
			"type":   "message",
			"status": itemStatus,
			"role":   "assistant",
			"content": []any{
				map[string]any{
					"type":        "output_text",
					"text":        text,
					"annotations": []any{},
				},
			},
		})
	}
	for _, tc := range calls {
		output = append(output, map[string]any{
			"id":        "fc_" + strings.TrimPrefix(tc.ID, "call_"),
			"type":      "function_call",
			"status":    "completed",
			"call_id":   tc.ID,
			"name":      tc.Name,
			"arguments": string(tc.Arguments),
		})
	}
	resp := map[string]any{
		"id":         respID,
		"object":     "response",
		"created_at": createdAt,
		"status":     status,
		"model":      model,
		"output":     output,
	}
	if status == "incomplete" {
		resp["incomplete_details"] = map[string]any{"reason": "max_output_tokens"}
	}
	if status == "completed" || status == "incomplete" {
		resp["output_text"] = text
		resp["usage"] = map[string]any{
			"input_tokens":          inTok,
			"input_tokens_details":  map[string]any{"cached_tokens": 0},
			"output_tokens":         outTok,
			"output_tokens_details": map[string]any{"reasoning_tokens": reasonTok},
			"total_tokens":          inTok + outTok,
		}
	}
	return resp
}

func (s *Server) responsesStreamOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey, acct string, opt chatDispatchOpts) (int, bool) {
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
			logf("pump_error acct=%s proto=responses err=%v", acct, err)
		}
	}()

	nowSec := time.Now().Unix()
	respID := "resp_" + shortHash(convKey+newUUID())
	msgID := "msg_" + shortHash(newUUID())
	seq := 0
	nextSeq := func() int {
		v := seq
		seq++
		return v
	}

	writeResponsesEvent(w, fl, "response.created", map[string]any{
		"type":            "response.created",
		"sequence_number": nextSeq(),
		"response":        buildResponseObject(respID, opt.displayModel, "in_progress", nowSec, "", "", "", "", "", opt.promptTokens, 0, 0),
	})
	writeResponsesEvent(w, fl, "response.in_progress", map[string]any{
		"type":            "response.in_progress",
		"sequence_number": nextSeq(),
		"response":        buildResponseObject(respID, opt.displayModel, "in_progress", nowSec, "", "", "", "", "", opt.promptTokens, 0, 0),
	})

	hb := time.Duration(s.cfg.Upstream.HeartbeatSeconds) * time.Second
	ticker := time.NewTicker(hb)
	defer ticker.Stop()

	reasonID := "rs_" + shortHash(newUUID())
	reasonOpened := false
	reasonClosed := false
	reasonOutIdx := -1
	msgOutIdx := -1
	nextOutIdx := 0
	var emittedReason strings.Builder

	openReason := func() {
		if reasonOpened || reasonClosed {
			return
		}
		reasonOpened = true
		reasonOutIdx = nextOutIdx
		nextOutIdx++
		writeResponsesEvent(w, fl, "response.output_item.added", map[string]any{
			"type":            "response.output_item.added",
			"sequence_number": nextSeq(),
			"output_index":    reasonOutIdx,
			"item": map[string]any{
				"id":      reasonID,
				"type":    "reasoning",
				"status":  "in_progress",
				"summary": []any{},
			},
		})
		writeResponsesEvent(w, fl, "response.reasoning_summary_part.added", map[string]any{
			"type":            "response.reasoning_summary_part.added",
			"sequence_number": nextSeq(),
			"item_id":         reasonID,
			"output_index":    reasonOutIdx,
			"summary_index":   0,
			"part": map[string]any{
				"type": "summary_text",
				"text": "",
			},
		})
	}

	reasonFinalStatus := "completed"
	closeReason := func(status string) {
		if !reasonOpened || reasonClosed {
			return
		}
		reasonClosed = true
		if status == "" {
			status = "completed"
		}
		reasonFinalStatus = status
		fullR := emittedReason.String()
		writeResponsesEvent(w, fl, "response.reasoning_summary_part.done", map[string]any{
			"type":            "response.reasoning_summary_part.done",
			"sequence_number": nextSeq(),
			"item_id":         reasonID,
			"output_index":    reasonOutIdx,
			"summary_index":   0,
			"part": map[string]any{
				"type": "summary_text",
				"text": fullR,
			},
		})
		writeResponsesEvent(w, fl, "response.output_item.done", map[string]any{
			"type":            "response.output_item.done",
			"sequence_number": nextSeq(),
			"output_index":    reasonOutIdx,
			"item": map[string]any{
				"id":     reasonID,
				"type":   "reasoning",
				"status": status,
				"summary": []any{
					map[string]any{"type": "summary_text", "text": fullR},
				},
			},
		})
	}

	msgOpened := false
	openMsg := func() {
		if msgOpened {
			return
		}
		closeReason("completed")
		msgOpened = true
		msgOutIdx = nextOutIdx
		nextOutIdx++
		writeResponsesEvent(w, fl, "response.output_item.added", map[string]any{
			"type":            "response.output_item.added",
			"sequence_number": nextSeq(),
			"output_index":    msgOutIdx,
			"item": map[string]any{
				"id":      msgID,
				"type":    "message",
				"status":  "in_progress",
				"role":    "assistant",
				"content": []any{},
			},
		})
		writeResponsesEvent(w, fl, "response.content_part.added", map[string]any{
			"type":            "response.content_part.added",
			"sequence_number": nextSeq(),
			"item_id":         msgID,
			"output_index":    msgOutIdx,
			"content_index":   0,
			"part": map[string]any{
				"type":        "output_text",
				"text":        "",
				"annotations": []any{},
			},
		})
	}

	var emittedText strings.Builder
	wrote := false
	sawRawText := false
	sawFinish := false
	maxRunes := maxRunesForTokens(opt.maxTokens)
	usedRunes := 0
	hitMaxTokens := false
	var toolFilter *doubao.ToolStreamFilter
	if len(opt.tools) > 0 && opt.toolChoice != "none" {
		toolFilter = doubao.NewToolStreamFilter(opt.tools, "call_")
	}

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

loop:
	for !hitMaxTokens {
		select {
		case <-r.Context().Done():
			logf("client_gone acct=%s proto=responses elapsed=%s", acct, time.Since(opt.started).Round(time.Millisecond))
			return 0, false
		case <-ticker.C:
			_, _ = fmt.Fprint(w, ": ping\n\n")
			if fl != nil {
				fl.Flush()
			}
		case e, ok := <-sk.ch:
			if !ok {
				if pumpErr != nil || !sawFinish {
					errMsg := "上游流未收到结束事件即关闭 (unexpected EOF)"
					if pumpErr != nil {
						errMsg = "上游流式传输中断: " + pumpErr.Error()
					} else {
						logf("pump_eof_without_finish acct=%s proto=responses stream=true", acct)
					}
					writeResponsesEvent(w, fl, "response.failed", map[string]any{
						"type":            "response.failed",
						"sequence_number": nextSeq(),
						"response": map[string]any{
							"id": respID, "object": "response", "status": "failed",
							"error": map[string]any{"code": "upstream_error", "message": errMsg},
						},
					})
					chars := utf8.RuneCountInString(emittedText.String())
					latMs := int(time.Since(opt.started) / time.Millisecond)
					s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusBadGateway, latMs)
					s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusBadGateway, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path, Error: errMsg})
					return http.StatusBadGateway, false
				}
				break loop
			}
			switch e.kind {
			case evConv:
				s.setConv(convKey, e.conv, e.section, acct)
			case evReason:
				if e.text != "" && !msgOpened {
					part, cut := applyBudget(e.text)
					if part != "" {
						openReason()
						emittedReason.WriteString(part)
						writeResponsesEvent(w, fl, "response.reasoning_summary_text.delta", map[string]any{
							"type":            "response.reasoning_summary_text.delta",
							"sequence_number": nextSeq(),
							"item_id":         reasonID,
							"output_index":    reasonOutIdx,
							"summary_index":   0,
							"delta":           part,
						})
					}
					if cut {
						hitMaxTokens = true
					}
				}
			case evText:
				if e.text != "" {
					sawRawText = true
				}
				chunk := e.text
				if toolFilter != nil {
					chunk = toolFilter.Feed(chunk)
				}
				part, cut := applyBudget(chunk)
				if part != "" {
					openMsg()
					wrote = true
					emittedText.WriteString(part)
					writeResponsesEvent(w, fl, "response.output_text.delta", map[string]any{
						"type":            "response.output_text.delta",
						"sequence_number": nextSeq(),
						"item_id":         msgID,
						"output_index":    msgOutIdx,
						"content_index":   0,
						"delta":           part,
					})
				}
				if cut {
					hitMaxTokens = true
				}
			case evFinish:
				sawFinish = true
				if !wrote && !sawRawText && e.brief != "" {
					chunk := e.brief
					if toolFilter != nil {
						chunk = toolFilter.Feed(chunk)
					}
					part, cut := applyBudget(chunk)
					if part != "" {
						openMsg()
						wrote = true
						emittedText.WriteString(part)
						writeResponsesEvent(w, fl, "response.output_text.delta", map[string]any{
							"type":            "response.output_text.delta",
							"sequence_number": nextSeq(),
							"item_id":         msgID,
							"output_index":    msgOutIdx,
							"content_index":   0,
							"delta":           part,
						})
					}
					if cut {
						hitMaxTokens = true
					}
				}
			}
		}
	}

	var rawToolCalls []doubao.ParsedToolCall
	var toolCalls []doubao.ParsedToolCall
	if toolFilter != nil && !hitMaxTokens {
		rem, calls := toolFilter.Flush()
		if rem != "" {
			part, cut := applyBudget(rem)
			if part != "" {
				openMsg()
				wrote = true
				emittedText.WriteString(part)
				writeResponsesEvent(w, fl, "response.output_text.delta", map[string]any{
					"type":            "response.output_text.delta",
					"sequence_number": nextSeq(),
					"item_id":         msgID,
					"output_index":    msgOutIdx,
					"content_index":   0,
					"delta":           part,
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

	if hitMaxTokens && !msgOpened {
		closeReason("incomplete")
	} else {
		closeReason("completed")
	}
	fullText := emittedText.String()
	reasonStr := emittedReason.String()
	finalReasonID := ""
	if reasonOpened && reasonStr != "" {
		finalReasonID = reasonID
	}
	finalStatus := "completed"
	finalEvent := "response.completed"
	if hitMaxTokens {
		finalStatus = "incomplete"
		finalEvent = "response.incomplete"
	}
	finalMsgID := ""
	if msgOpened || (len(toolCalls) == 0 && !hitMaxTokens) {
		openMsg()
		finalMsgID = msgID
		writeResponsesEvent(w, fl, "response.output_text.done", map[string]any{
			"type":            "response.output_text.done",
			"sequence_number": nextSeq(),
			"item_id":         msgID,
			"output_index":    msgOutIdx,
			"content_index":   0,
			"text":            fullText,
		})
		writeResponsesEvent(w, fl, "response.content_part.done", map[string]any{
			"type":            "response.content_part.done",
			"sequence_number": nextSeq(),
			"item_id":         msgID,
			"output_index":    msgOutIdx,
			"content_index":   0,
			"part": map[string]any{
				"type":        "output_text",
				"text":        fullText,
				"annotations": []any{},
			},
		})
		writeResponsesEvent(w, fl, "response.output_item.done", map[string]any{
			"type":            "response.output_item.done",
			"sequence_number": nextSeq(),
			"item_id":         msgID,
			"output_index":    msgOutIdx,
			"item": map[string]any{
				"id":     msgID,
				"type":   "message",
				"status": finalStatus,
				"role":   "assistant",
				"content": []any{
					map[string]any{
						"type":        "output_text",
						"text":        fullText,
						"annotations": []any{},
					},
				},
			},
		})
	}
	for _, tc := range toolCalls {
		outIdx := nextOutIdx
		nextOutIdx++
		fcID := "fc_" + strings.TrimPrefix(tc.ID, "call_")
		argsStr := string(tc.Arguments)
		writeResponsesEvent(w, fl, "response.output_item.added", map[string]any{
			"type":            "response.output_item.added",
			"sequence_number": nextSeq(),
			"output_index":    outIdx,
			"item": map[string]any{
				"id":        fcID,
				"type":      "function_call",
				"status":    "in_progress",
				"call_id":   tc.ID,
				"name":      tc.Name,
				"arguments": "",
			},
		})
		writeResponsesEvent(w, fl, "response.function_call_arguments.delta", map[string]any{
			"type":            "response.function_call_arguments.delta",
			"sequence_number": nextSeq(),
			"item_id":         fcID,
			"output_index":    outIdx,
			"delta":           argsStr,
		})
		writeResponsesEvent(w, fl, "response.function_call_arguments.done", map[string]any{
			"type":            "response.function_call_arguments.done",
			"sequence_number": nextSeq(),
			"item_id":         fcID,
			"output_index":    outIdx,
			"arguments":       argsStr,
		})
		writeResponsesEvent(w, fl, "response.output_item.done", map[string]any{
			"type":            "response.output_item.done",
			"sequence_number": nextSeq(),
			"output_index":    outIdx,
			"item": map[string]any{
				"id":        fcID,
				"type":      "function_call",
				"status":    "completed",
				"call_id":   tc.ID,
				"name":      tc.Name,
				"arguments": argsStr,
			},
		})
	}
	reasonTok := estimateTokens(reasonStr)
	outTok := estimateTokens(fullText + reasonStr + toolCallsPayloadText(toolCalls))
	if hitMaxTokens && opt.maxTokens > 0 {
		if att := estimateTokens(fullText + reasonStr + toolCallsPayloadText(rawToolCalls)); att > outTok {
			outTok = att
		}
		if outTok > opt.maxTokens {
			outTok = opt.maxTokens
		}
	}
	if reasonTok > outTok {
		reasonTok = outTok
	}
	writeResponsesEvent(w, fl, finalEvent, map[string]any{
		"type":            finalEvent,
		"sequence_number": nextSeq(),
		"response":        buildResponseObject(respID, opt.displayModel, finalStatus, nowSec, finalReasonID, reasonStr, reasonFinalStatus, finalMsgID, fullText, opt.promptTokens, outTok, reasonTok, toolCalls...),
	})

	chars := utf8.RuneCountInString(fullText)
	if chars == 0 && len(toolCalls) == 0 && reasonStr == "" && !hitMaxTokens {
		s.deleteConv(convKey)
	}
	postQuota := false
	if !opt.skipPostQuota {
		postQuota = s.checkPostStreamQuota(r.Context(), acct, convKey, fullText, reasonStr)
	}
	logf("ok acct=%s model=%s proto=responses stream=true status=%s latency=%s chars=%d", acct, opt.displayModel, finalStatus, time.Since(opt.started).Round(time.Millisecond), chars)
	latMs := int(time.Since(opt.started) / time.Millisecond)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false
	}
	return http.StatusOK, false
}

type respWholeSink struct {
	text      strings.Builder
	reason    strings.Builder
	brief     string
	conv      string
	sec       string
	sawFinish bool
}

func (c *respWholeSink) OnText(d string)                 { c.text.WriteString(d) }
func (c *respWholeSink) OnReasoning(d string)            { c.reason.WriteString(d) }
func (c *respWholeSink) OnConversation(conv, sec string) { c.conv, c.sec = conv, sec }
func (c *respWholeSink) OnFinish(_ int, brief string)    { c.sawFinish = true; c.brief = brief }

func (s *Server) responsesWholeOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey, acct string, opt chatDispatchOpts) (int, bool) {
	col := &respWholeSink{}
	if err := doubao.Pump(body, col); err != nil && err != io.EOF {
		writeErr(w, http.StatusBadGateway, "上游响应流中断: "+err.Error(), "upstream_stream_error", "api_error")
		return http.StatusBadGateway, false
	}
	if !col.sawFinish {
		logf("pump_eof_without_finish acct=%s proto=responses stream=false", acct)
		writeErr(w, http.StatusBadGateway, "上游流未收到结束事件即关闭 (unexpected EOF)", "upstream_stream_error", "api_error")
		return http.StatusBadGateway, false
	}
	if col.conv != "" {
		s.setConv(convKey, col.conv, col.sec, acct)
	}
	rawText := col.text.String()
	if rawText == "" {
		rawText = col.brief
	}
	rawReason := col.reason.String()
	if rawText == "" && rawReason == "" {
		writeErr(w, http.StatusBadGateway, "上游没有返回内容（empty_response）", "empty_response", "api_error")
		return http.StatusBadGateway, false
	}
	text := rawText
	var rawCalls []doubao.ParsedToolCall
	if len(opt.tools) > 0 && opt.toolChoice != "none" {
		text, rawCalls = doubao.ExtractToolCalls(text, opt.tools, "call_")
	}
	extractedText := text
	reasoning := rawReason
	toolCalls := rawCalls
	respStatus := "completed"
	reasonStatus := "completed"
	if maxRunes := maxRunesForTokens(opt.maxTokens); maxRunes > 0 {
		rem := maxRunes
		rPart, rUsed, rCut := takeRunes(reasoning, rem)
		reasoning = rPart
		rem -= rUsed
		if rCut {
			text = ""
			toolCalls = nil
			respStatus = "incomplete"
			reasonStatus = "incomplete"
		} else {
			tPart, tUsed, tCut := takeRunes(text, rem)
			text = tPart
			rem -= tUsed
			if tCut {
				toolCalls = nil
				respStatus = "incomplete"
			} else if len(rawCalls) > 0 {
				var tcCut bool
				toolCalls, _, tcCut = filterToolCallsByBudget(rawCalls, maxRunes, maxRunes-rem)
				if tcCut {
					respStatus = "incomplete"
				}
			}
		}
	}
	respID := "resp_" + shortHash(convKey+newUUID())
	reasonID := ""
	if reasoning != "" {
		reasonID = "rs_" + shortHash(newUUID())
	}
	msgID := ""
	if text != "" || (len(toolCalls) == 0 && reasoning == "" && respStatus == "completed") {
		msgID = "msg_" + shortHash(newUUID())
	}
	reasonTok := estimateTokens(reasoning)
	outTok := estimateTokens(text + reasoning + toolCallsPayloadText(toolCalls))
	if respStatus == "incomplete" && opt.maxTokens > 0 {
		if att := estimateTokens(extractedText + rawReason + toolCallsPayloadText(rawCalls)); att > outTok {
			outTok = att
		}
		if outTok > opt.maxTokens {
			outTok = opt.maxTokens
		}
	}
	if reasonTok > outTok {
		reasonTok = outTok
	}
	if acct != "" {
		w.Header().Set("X-Doubao-Account", acct)
	}
	writeJSON(w, http.StatusOK, buildResponseObject(respID, opt.displayModel, respStatus, time.Now().Unix(), reasonID, reasoning, reasonStatus, msgID, text, opt.promptTokens, outTok, reasonTok, toolCalls...))

	chars := utf8.RuneCountInString(text)
	postQuota := false
	if !opt.skipPostQuota {
		postQuota = s.checkPostStreamQuota(r.Context(), acct, convKey, rawText, rawReason)
	}
	logf("ok acct=%s model=%s proto=responses stream=false status=%s latency=%s chars=%d", acct, opt.displayModel, respStatus, time.Since(opt.started).Round(time.Millisecond), chars)
	latMs := int(time.Since(opt.started) / time.Millisecond)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false
	}
	return http.StatusOK, false
}
