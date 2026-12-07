package server

import (
	"bufio"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxReqLogsMem = 500

// RequestLog 网关请求日志（含实际调度命中的豆包账号）。
type RequestLog struct {
	TS        string `json:"ts"`
	Model     string `json:"model"`
	Account   string `json:"account"`
	Status    int    `json:"status"`
	LatencyMs int    `json:"latency_ms"`
	Chars     int    `json:"chars"`
	Conv      string `json:"conv"`
	Endpoint  string `json:"endpoint,omitempty"`
	Error     string `json:"error"`
}

var (
	reqLogMu   sync.RWMutex
	reqLogsBuf []RequestLog
)

func (s *Server) reqLogsPath() string {
	if p := os.Getenv("DOUBAO2API_REQLOGS"); p != "" {
		return p
	}
	return filepath.Join(filepath.Dir(s.usagePath()), "request_logs.jsonl")
}

// loadRequestLogs 启动时从 JSONL 末尾加载最近 maxReqLogsMem 条请求日志。
func (s *Server) loadRequestLogs() {
	f, err := os.Open(s.reqLogsPath())
	if err != nil {
		return
	}
	defer f.Close()

	var loaded []RequestLog
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 512*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var item RequestLog
		if json.Unmarshal([]byte(line), &item) == nil && item.TS != "" {
			loaded = append(loaded, item)
		}
	}
	if len(loaded) > maxReqLogsMem {
		loaded = loaded[len(loaded)-maxReqLogsMem:]
	}
	reqLogMu.Lock()
	reqLogsBuf = loaded
	reqLogMu.Unlock()
}

// recordRequestLog 记录单条请求日志到内存环和 JSONL 持久化文件。
func (s *Server) recordRequestLog(entry RequestLog) {
	if entry.TS == "" {
		entry.TS = time.Now().Format("2006-01-02 15:04:05")
	}
	if entry.LatencyMs < 0 {
		entry.LatencyMs = 0
	}
	entry.Error = truncate(strings.TrimSpace(entry.Error), 300)

	b, _ := json.Marshal(entry)

	reqLogMu.Lock()
	reqLogsBuf = append(reqLogsBuf, entry)
	if len(reqLogsBuf) > maxReqLogsMem {
		reqLogsBuf = append([]RequestLog(nil), reqLogsBuf[len(reqLogsBuf)-maxReqLogsMem:]...)
	}
	if f, err := os.OpenFile(s.reqLogsPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
		_, _ = f.Write(append(b, '\n'))
		f.Close()
	}
	reqLogMu.Unlock()
}

func endpointProtoLabel(endpoint string) string {
	switch {
	case strings.Contains(endpoint, "responses"):
		return "responses"
	case strings.Contains(endpoint, "messages"):
		return "messages"
	case strings.Contains(endpoint, "completions"):
		return "chat"
	case endpoint != "":
		return endpoint
	default:
		return "api"
	}
}

func shortConvID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	if len(id) > 12 {
		return id[:8]
	}
	return id
}

// cleanConvDisplay 把冗长的客户端元数据标识（如 Claude Code JSON user_id 或超长 UUID）整理为简洁可读的会话标签。
func cleanConvDisplay(raw, endpoint string) string {
	raw = strings.TrimSpace(raw)
	proto := endpointProtoLabel(endpoint)
	if raw == "" {
		return proto
	}
	// 1. 新版 Claude Code JSON 格式: {"device_id":"...","account_uuid":"","session_id":"1c1be658-..."}
	if strings.HasPrefix(raw, "{") && strings.HasSuffix(raw, "}") {
		var meta struct {
			SessionID      string `json:"session_id"`
			ConversationID string `json:"conversation_id"`
			ConversationId string `json:"conversationId"`
			DeviceID       string `json:"device_id"`
		}
		if json.Unmarshal([]byte(raw), &meta) == nil {
			for _, cand := range []string{meta.SessionID, meta.ConversationID, meta.ConversationId, meta.DeviceID} {
				if sid := shortConvID(cand); sid != "" {
					return proto + " · " + sid
				}
			}
		}
	}
	// 2. 旧版 Claude Code 格式: user_<hash>_account__session_<uuid>
	if idx := strings.Index(raw, "_session_"); idx >= 0 {
		if sid := shortConvID(raw[idx+len("_session_"):]); sid != "" {
			return proto + " · " + sid
		}
	}
	// 3. 普通自定义会话名保持原样，超长则截断避免撑爆日志表格
	runes := []rune(raw)
	if len(runes) > 28 {
		return string(runes[:24]) + "…"
	}
	return raw
}

// formatConvLabel 把内部 conversationKey 转为可读的会话/来源标识（剥离租户隔离前缀 k:<id>|）。
func formatConvLabel(convKey, endpoint string) string {
	if strings.HasPrefix(convKey, "k:") {
		if idx := strings.IndexByte(convKey, '|'); idx >= 0 {
			convKey = convKey[idx+1:]
		}
	}
	switch {
	case strings.HasPrefix(convKey, "c:"):
		return cleanConvDisplay(strings.TrimPrefix(convKey, "c:"), endpoint)
	case strings.HasPrefix(convKey, "u:"):
		return cleanConvDisplay(strings.TrimPrefix(convKey, "u:"), endpoint)
	}
	return endpointProtoLabel(endpoint)
}

// adminListLogs 返回最近请求日志（倒序，最新在前）。
func (s *Server) adminListLogs(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if q := r.URL.Query().Get("limit"); q != "" {
		if n, err := strconv.Atoi(q); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > maxReqLogsMem {
		limit = maxReqLogsMem
	}

	reqLogMu.RLock()
	n := len(reqLogsBuf)
	if limit > n {
		limit = n
	}
	out := make([]RequestLog, 0, limit)
	for i := n - 1; i >= n-limit; i-- {
		item := reqLogsBuf[i]
		if strings.HasPrefix(strings.TrimSpace(item.Conv), "{") || strings.Contains(item.Conv, "_session_") {
			item.Conv = cleanConvDisplay(item.Conv, item.Endpoint)
		}
		out = append(out, item)
	}
	reqLogMu.RUnlock()

	writeJSON(w, http.StatusOK, map[string]any{"logs": out})
}
