package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
