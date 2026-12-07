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
