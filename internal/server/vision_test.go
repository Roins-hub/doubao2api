package server

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func makeTinyPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 4, 3))
	img.Set(0, 0, color.RGBA{255, 0, 0, 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestVisionOpenAIAndAnthropic4StepUpload(t *testing.T) {
	var mu sync.Mutex
	steps := []string{}
	var chatBodies []string
	var srvURL string

	mux := http.NewServeMux()
	mux.HandleFunc("/alice/resource/prepare_upload", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		steps = append(steps, "prepare_upload")
		mu.Unlock()
		host := strings.TrimPrefix(srvURL, "http://")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0,
			"data": map[string]any{
				"upload_host": host,
				"service_id":  "svc-test",
				"upload_auth_token": map[string]any{
					"access_key":    "AK_TEST",
					"secret_key":    "SK_TEST",
					"session_token": "ST_TEST",
				},
			},
		})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		act := r.URL.Query().Get("Action")
		if act == "ApplyImageUpload" {
			if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AK_TEST/") {
				t.Errorf("missing AWS4 signature on ApplyImageUpload: %q", r.Header.Get("Authorization"))
			}
			if r.Header.Get("Cookie") != "" {
				t.Errorf("ApplyImageUpload must NOT leak account Cookie")
			}
			mu.Lock()
			steps = append(steps, "ApplyImageUpload")
			mu.Unlock()
			host := strings.TrimPrefix(srvURL, "http://")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ResponseMetadata": map[string]any{"RequestId": "r1"},
				"Result": map[string]any{
					"UploadAddress": map[string]any{
						"SessionKey":  "sess-key-1",
						"UploadHosts": []string{host},
						"StoreInfos": []map[string]any{
							{"StoreUri": "tos-cn-i-test/abc123.png", "Auth": "upload-auth-1"},
						},
					},
				},
			})
			return
		}
		if act == "CommitImageUpload" {
			if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AK_TEST/") {
				t.Errorf("missing AWS4 signature on CommitImageUpload")
			}
			mu.Lock()
			steps = append(steps, "CommitImageUpload")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ResponseMetadata": map[string]any{"RequestId": "r2"},
				"Result": map[string]any{
					"Results": []map[string]any{{"UriStatus": 2000}},
				},
			})
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/upload/v1/tos-cn-i-test/abc123.png", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "upload-auth-1" || len(r.Header.Get("Content-CRC32")) != 8 {
			t.Errorf("missing storage upload headers")
		}
		mu.Lock()
		steps = append(steps, "storage_upload")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":2000}`))
	})
	mux.HandleFunc("/alice/resource/register", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		steps = append(steps, "register")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0,
			"data": map[string]any{
				"tos-cn-i-test/abc123.png": map[string]any{"resource_id": "res-999"},
			},
		})
	})
	mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		steps = append(steps, "chat_completion")
		chatBodies = append(chatBodies, string(raw))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"图里是红色像素\"}\n\nevent: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"图里是红色像素\"}}\n\n"))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	s, _ := newAuditTestServer(t, srv.URL, nil)

	pngB64 := base64.StdEncoding.EncodeToString(makeTinyPNG(t))

	// 1) OpenAI /v1/chat/completions with data URI image + text
	oaiPayload := `{"model":"deepseek","messages":[{"role":"user","content":[{"type":"text","text":"这张图是什么？"},{"type":"image_url","image_url":{"url":"data:image/png;base64,` + pngB64 + `"}}]}]}`
	rec := post(t, s, oaiPayload)
	if rec.Code != http.StatusOK {
		t.Fatalf("OpenAI vision failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "图里是红色像素") {
		t.Fatalf("unexpected OpenAI reply: %s", rec.Body.String())
	}

	wantSteps := "prepare_upload,ApplyImageUpload,storage_upload,CommitImageUpload,register,chat_completion"
	if got := strings.Join(steps, ","); got != wantSteps {
		t.Fatalf("unexpected upload step sequence:\ngot:  %s\nwant: %s", got, wantSteps)
	}
	if !strings.Contains(chatBodies[0], `"block_type":10052`) || !strings.Contains(chatBodies[0], `"uri":"tos-cn-i-test/abc123.png"`) || !strings.Contains(chatBodies[0], `"width":4`) || !strings.Contains(chatBodies[0], `"height":3`) {
		t.Fatalf("chat body missing 10052 attachment_block: %s", chatBodies[0])
	}

	// 2) OpenAI image-only (no text block)
	oaiImgOnly := `{"model":"deepseek","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + pngB64 + `"}}]}]}`
	recOnly := post(t, s, oaiImgOnly)
	if recOnly.Code != http.StatusOK {
		t.Fatalf("OpenAI image-only failed: code=%d body=%s", recOnly.Code, recOnly.Body.String())
	}

	// 3) Anthropic /v1/messages with base64 image block
	anthBody := `{"model":"deepseek","max_tokens":256,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + pngB64 + `"}},{"type":"text","text":"描述这张图片"}]}]}`
	areq := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(anthBody))
	areq.Header.Set("x-api-key", "sk-down")
	arec := httptest.NewRecorder()
	s.ServeHTTP(arec, areq)
	if arec.Code != http.StatusOK {
		t.Fatalf("Anthropic vision failed: code=%d body=%s", arec.Code, arec.Body.String())
	}
	if !strings.Contains(arec.Body.String(), "图里是红色像素") {
		t.Fatalf("unexpected Anthropic reply: %s", arec.Body.String())
	}
	if len(chatBodies) != 3 || !strings.Contains(chatBodies[2], `"block_type":10052`) {
		t.Fatalf("Anthropic chat body missing 10052 attachment_block")
	}

	// 4) SSRF guard rejects localhost image URL with 400
	ssrfPayload := `{"model":"deepseek","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://127.0.0.1:8080/secret.png"}}]}]}`
	recSSRF := post(t, s, ssrfPayload)
	if recSSRF.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on SSRF image URL, got %d: %s", recSSRF.Code, recSSRF.Body.String())
	}
}
