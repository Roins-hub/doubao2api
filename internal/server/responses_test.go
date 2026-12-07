package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestResponsesAPIStreamAndNonStream(t *testing.T) {
	f := newFakeDoubao(t)
	s, _ := newAuditTestServer(t, f.srv.URL, nil)

	// 1) Streaming on /responses (the exact path sub2api probes!)
	req := httptest.NewRequest(http.MethodPost, "/responses", strings.NewReader(`{
		"model":"deepseek",
		"instructions":"你是助手",
		"input":[{"role":"user","content":[{"type":"input_text","text":"hi"}]}],
		"stream":true
	}`))
	req.Header.Set("Authorization", "Bearer sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("responses stream code=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		"event: response.created",
		"event: response.in_progress",
		"event: response.output_item.added",
		"event: response.content_part.added",
		"event: response.output_text.delta",
		"event: response.output_text.done",
		"event: response.content_part.done",
		"event: response.output_item.done",
		"event: response.completed",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing SSE event %q in:\n%s", want, body)
		}
	}

	// 2) Non-streaming on /v1/responses with string input
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"hi","stream":false}`))
	req2.Header.Set("Authorization", "Bearer sk-down")
	rec2 := httptest.NewRecorder()
	s.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("responses non-stream code=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if !strings.Contains(rec2.Body.String(), `"object":"response"`) || !strings.Contains(rec2.Body.String(), `"status":"completed"`) {
		t.Fatalf("unexpected non-stream response: %s", rec2.Body.String())
	}
}

func TestResponsesPrematureEOFStreamingAndNonStreaming(t *testing.T) {
	// 上游只发一段正文就提前断流，不发 SSE_REPLY_END
	eofSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"半截回答\"}\n\n"))
	}))
	defer eofSrv.Close()

	s, _ := newAuditTestServer(t, eofSrv.URL, nil)

	// 1) 流式提前 EOF：必须下发 response.failed，绝不发 response.completed
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"hi","stream":true}`))
	req.Header.Set("Authorization", "Bearer sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	body := rec.Body.String()
	if !strings.Contains(body, "event: response.failed") || !strings.Contains(body, "unexpected EOF") {
		t.Fatalf("expected response.failed on premature EOF, got:\n%s", body)
	}
	if strings.Contains(body, "event: response.completed") {
		t.Fatalf("must NOT emit response.completed on premature EOF:\n%s", body)
	}

	// 2) 非流式提前 EOF：必须返回 502 Bad Gateway，不把部分正文当 200 成功返回
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"hi","stream":false}`))
	req2.Header.Set("Authorization", "Bearer sk-down")
	rec2 := httptest.NewRecorder()
	s.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on non-stream premature EOF, got %d: %s", rec2.Code, rec2.Body.String())
	}
}

func TestResponsesMaxOutputTokensStreamingAndNonStreaming(t *testing.T) {
	longText := strings.Repeat("这是一个很长的输出片段用来测试上限截断。", 20)
	longSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		rs := []rune(longText)
		for i := 0; i < len(rs); i += 10 {
			end := i + 10
			if end > len(rs) {
				end = len(rs)
			}
			b, _ := json.Marshal(map[string]string{"text": string(rs[i:end])})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		}
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer longSrv.Close()

	s, _ := newAuditTestServer(t, longSrv.URL, nil)

	// 1) 流式 max_output_tokens=10：按预算截断并发出 response.incomplete（reason=max_output_tokens）
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"写长文","stream":true,"max_output_tokens":10}`))
	req.Header.Set("Authorization", "Bearer sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("stream code=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: response.incomplete") || !strings.Contains(body, `"reason":"max_output_tokens"`) {
		t.Fatalf("expected response.incomplete with max_output_tokens, got:\n%s", body)
	}
	if strings.Contains(body, "event: response.completed") {
		t.Fatalf("must NOT emit response.completed when truncated by max_output_tokens:\n%s", body)
	}

	// 2) 非流式 max_output_tokens=10：返回 status=incomplete 且 output_text 严格不超预算
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"写长文","stream":false,"max_output_tokens":10}`))
	req2.Header.Set("Authorization", "Bearer sk-down")
	rec2 := httptest.NewRecorder()
	s.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("non-stream code=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var obj struct {
		Status            string         `json:"status"`
		OutputText        string         `json:"output_text"`
		IncompleteDetails map[string]any `json:"incomplete_details"`
		Usage             struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &obj); err != nil {
		t.Fatalf("unmarshal non-stream response: %v", err)
	}
	if obj.Status != "incomplete" || obj.IncompleteDetails["reason"] != "max_output_tokens" {
		t.Fatalf("expected incomplete/max_output_tokens, got: %+v", obj)
	}
	if maxR := maxRunesForTokens(10); utf8.RuneCountInString(obj.OutputText) > maxR {
		t.Fatalf("output_text runes=%d exceeds budget=%d", utf8.RuneCountInString(obj.OutputText), maxR)
	}
	if obj.Usage.OutputTokens > 10 {
		t.Fatalf("usage.output_tokens=%d exceeds max_output_tokens=10", obj.Usage.OutputTokens)
	}
}

func TestResponsesMaxOutputTokensPureToolCallAndReasoning(t *testing.T) {
	// 1) 纯工具调用超限（流式 + 非流式）：
	// 必须返回 incomplete (reason=max_output_tokens)，不得发出超额/不完整的可执行 function_call，且 output_tokens 非零且不超过预算
	hugeCmd := strings.Repeat("echo hello_world_12345; ", 20)
	pureToolOut := `<doubao_tool_call>{"name":"workspace_shell","arguments":{"command":"` + hugeCmd + `"}}</doubao_tool_call>`
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		b, _ := json.Marshal(map[string]string{"text": pureToolOut})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer toolSrv.Close()

	sTool, _ := newAuditTestServer(t, toolSrv.URL, nil)
	toolSchema := `[{"type":"function","name":"workspace_shell","description":"Run shell","parameters":{"type":"object","properties":{"command":{"type":"string"}}}}]`

	// 1a) 流式纯工具调用超限
	reqS := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"执行命令","stream":true,"max_output_tokens":10,"tools":`+toolSchema+`}`))
	reqS.Header.Set("Authorization", "Bearer sk-down")
	recS := httptest.NewRecorder()
	sTool.ServeHTTP(recS, reqS)
	bodyS := recS.Body.String()
	if !strings.Contains(bodyS, "event: response.incomplete") || !strings.Contains(bodyS, `"reason":"max_output_tokens"`) {
		t.Fatalf("expected stream response.incomplete on over-budget tool call, got:\n%s", bodyS)
	}
	if strings.Contains(bodyS, "event: response.completed") {
		t.Fatalf("must NOT emit response.completed on over-budget tool call:\n%s", bodyS)
	}
	if strings.Contains(bodyS, `"type":"function_call"`) {
		t.Fatalf("must NOT emit over-budget executable function_call:\n%s", bodyS)
	}
	if strings.Contains(bodyS, `"output_tokens":0`) {
		t.Fatalf("expected non-zero output_tokens on over-budget tool call:\n%s", bodyS)
	}

	// 1b) 非流式纯工具调用超限
	reqW := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"执行命令","stream":false,"max_output_tokens":10,"tools":`+toolSchema+`}`))
	reqW.Header.Set("Authorization", "Bearer sk-down")
	recW := httptest.NewRecorder()
	sTool.ServeHTTP(recW, reqW)
	var objW struct {
		Status            string           `json:"status"`
		Output            []map[string]any `json:"output"`
		IncompleteDetails map[string]any   `json:"incomplete_details"`
		Usage             struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(recW.Body.Bytes(), &objW); err != nil {
		t.Fatalf("unmarshal non-stream over-budget tool response: %v (%s)", err, recW.Body.String())
	}
	if objW.Status != "incomplete" || objW.IncompleteDetails["reason"] != "max_output_tokens" {
		t.Fatalf("expected incomplete/max_output_tokens, got: %+v", objW)
	}
	for _, it := range objW.Output {
		if it["type"] == "function_call" {
			t.Fatalf("must NOT emit over-budget function_call in non-stream output: %+v", objW.Output)
		}
	}
	if objW.Usage.OutputTokens <= 0 || objW.Usage.OutputTokens > 10 {
		t.Fatalf("expected 0 < output_tokens <= 10, got %d", objW.Usage.OutputTokens)
	}

	// 1c) 纯工具调用在预算内：完整下发 function_call 且 usage.output_tokens > 0
	reqOK := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"执行命令","stream":false,"max_output_tokens":1000,"tools":`+toolSchema+`}`))
	reqOK.Header.Set("Authorization", "Bearer sk-down")
	recOK := httptest.NewRecorder()
	sTool.ServeHTTP(recOK, reqOK)
	var objOK struct {
		Status string           `json:"status"`
		Output []map[string]any `json:"output"`
		Usage  struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(recOK.Body.Bytes(), &objOK); err != nil {
		t.Fatalf("unmarshal ok tool response: %v", err)
	}
	if objOK.Status != "completed" || len(objOK.Output) == 0 || objOK.Output[0]["type"] != "function_call" {
		t.Fatalf("expected completed function_call, got: %+v", objOK)
	}
	if objOK.Usage.OutputTokens <= 0 {
		t.Fatalf("expected non-zero output_tokens for pure tool call, got %d", objOK.Usage.OutputTokens)
	}

	// 2) 非流式含推理事件（block_type: 10040）+ 正文超出 max_output_tokens：
	// 非流式路径必须累计推理字符预算，超限时返回 incomplete 且记录 reasoning_tokens
	reasonTitle := strings.Repeat("深入分析系统架构与边界条件", 5) // 60 runes
	reasonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		rEv, _ := json.Marshal(map[string]any{
			"patch_op": []any{map[string]any{
				"patch_value": map[string]any{
					"content_block": []any{map[string]any{
						"block_type": 10040,
						"content":    map[string]any{"thinking_block": map[string]any{"streaming_title": reasonTitle}},
					}},
				},
			}},
		})
		_, _ = w.Write([]byte("event: STREAM_CHUNK\ndata: " + string(rEv) + "\n\n"))
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"最终答案正文内容\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer reasonSrv.Close()

	sReason, _ := newAuditTestServer(t, reasonSrv.URL, nil)
	reqR := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek","input":"分析一下","stream":false,"max_output_tokens":10}`))
	reqR.Header.Set("Authorization", "Bearer sk-down")
	recR := httptest.NewRecorder()
	sReason.ServeHTTP(recR, reqR)
	if recR.Code != http.StatusOK {
		t.Fatalf("reason non-stream code=%d body=%s", recR.Code, recR.Body.String())
	}
	var objR struct {
		Status            string         `json:"status"`
		OutputText        string         `json:"output_text"`
		IncompleteDetails map[string]any `json:"incomplete_details"`
		Usage             struct {
			OutputTokens        int `json:"output_tokens"`
			OutputTokensDetails struct {
				ReasoningTokens int `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(recR.Body.Bytes(), &objR); err != nil {
		t.Fatalf("unmarshal reason response: %v", err)
	}
	if objR.Status != "incomplete" || objR.IncompleteDetails["reason"] != "max_output_tokens" {
		t.Fatalf("expected non-stream reasoning budget overflow -> incomplete, got: %+v", objR)
	}
	if objR.OutputText != "" {
		t.Fatalf("expected text suppressed when reasoning alone exhausted budget, got %q", objR.OutputText)
	}
	if objR.Usage.OutputTokens <= 0 || objR.Usage.OutputTokens > 10 || objR.Usage.OutputTokensDetails.ReasoningTokens <= 0 {
		t.Fatalf("unexpected reasoning usage: %+v", objR.Usage)
	}
}
