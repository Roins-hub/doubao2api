// Package server 把豆包 /chat/completion 包装成 OpenAI 兼容接口。
package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
	"doubao2api/internal/pool"
)

const maxBodyBytes = 32 << 20
const convTTL = 24 * time.Hour

type convState struct {
	ConversationID string
	SectionID      string
	Account        string // 豆包会话归属账号，换号必须新建会话
	at             time.Time
}

// Server 网关主体。
type Server struct {
	cfg    *config.Config
	pool   *pool.Pool
	mux    *http.ServeMux
	http      *http.Client // 短请求（额度 / 签到 / 扫码 / tool_local）
	stream    *http.Client // 对话流：只限制首包响应超时，不截断长回答
	imageHTTP *http.Client // 远程图片下载专用客户端（拨号阶段强制校验公网 IP，防 SSRF / DNS rebinding）
	accs      map[string]config.Account

	modelSnap           atomic.Pointer[modelSnapshot] // 不可变模型配置快照，无锁原子发布/读取
	mu                  sync.Mutex                    // 保护 accs / fromFile
	convMu              sync.Mutex                    // 保护 convs（与账号锁解耦，避免大表清理阻塞账号读）
	proxyMu             sync.Mutex                    // 保护全局/按号代理客户端池
	proxyHTTP           map[string]*http.Client
	proxyStream         map[string]*http.Client
	fromFile            map[string]bool
	convs               map[string]convState
	upAt                time.Time
	transientRetryDelay time.Duration // 单号偶发 5xx 退避重试延迟，<=0 默认 1.5s
	agentPeekTimeout    time.Duration // Agent Bridge 流首包额度窥探最大等待时限，<=0 默认 2s
}

type ctxAccountLogKey struct{}

func withAccountLog(r *http.Request, label string) *http.Request {
	if label == "" {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), ctxAccountLogKey{}, label))
}

func accountLogFor(ctx context.Context, fallback string) string {
	if v, ok := ctx.Value(ctxAccountLogKey{}).(string); ok && v != "" {
		return v
	}
	return fallback
}

func (s *Server) getTransientRetryDelay() time.Duration {
	if s.transientRetryDelay > 0 {
		return s.transientRetryDelay
	}
	return 1500 * time.Millisecond
}

func (s *Server) getAgentPeekTimeout() time.Duration {
	if s.agentPeekTimeout > 0 {
		return s.agentPeekTimeout
	}
	return 2 * time.Second
}

func newTransport() *http.Transport {
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        50,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}
}

// New 构造服务。
func New(cfg *config.Config) *Server {
	timeout := time.Duration(cfg.Upstream.TimeoutSeconds) * time.Second
	st := newTransport()
	st.ResponseHeaderTimeout = timeout
	s := &Server{
		cfg:      cfg,
		pool:     pool.New(cfg.PoolOptions()),
		mux:      http.NewServeMux(),
		accs:     map[string]config.Account{},
		fromFile: map[string]bool{},
		convs:    map[string]convState{},
		upAt:     time.Now(),
		http:      &http.Client{Timeout: timeout, Transport: newTransport()},
		stream:    &http.Client{Transport: st},
		imageHTTP: doubao.NewSafeImageClient(timeout),
	}
	s.modelSnap.Store(newModelSnapshot(cfg, ""))
	for _, a := range cfg.Accounts {
		s.accs[a.Name] = a
		s.pool.Add(pool.Key{Name: a.Name, Key: a.Name, Priority: a.Priority})
	}
	s.loadPoolState()
	s.pool.SetOnChange(s.savePoolState)
	s.loadKeys()
	s.loadRequestLogs()
	s.mux.HandleFunc("POST /v1/chat/completions", s.withAuth(s.chatCompletions))
	s.mux.HandleFunc("POST /v1/messages", s.withAuth(s.anthropicMessages))
	s.mux.HandleFunc("POST /v1/responses", s.withAuth(s.openaiResponses))
	s.mux.HandleFunc("POST /responses", s.withAuth(s.openaiResponses))
	s.mux.HandleFunc("GET /v1/models", s.withAuth(s.models))
	s.mux.HandleFunc("GET /v1/models/{id}", s.withAuth(s.modelByID))
	s.loadAccountsFile() // 启动时加载 accounts.json（面板写入的账号）
	go s.checkinLoop()   // 每日自动签到
	s.mux.HandleFunc("GET /healthz", s.healthz)
	s.mux.HandleFunc("GET /status", s.withAuth(s.status))
	// 面板用的账号管理接口
	s.mux.HandleFunc("GET /admin/accounts", s.withAuth(s.adminListAccounts))
	s.mux.HandleFunc("GET /admin/quota", s.withAuth(s.adminQuota))
	s.mux.HandleFunc("GET /admin/models", s.withAuth(s.adminModels))
	s.mux.HandleFunc("POST /admin/reload-models", s.withAuth(s.adminReloadModels))
	s.mux.HandleFunc("GET /admin/proxy", s.withAuth(s.adminProxy))
	s.mux.HandleFunc("POST /admin/proxy", s.withAuth(s.adminProxy))
	s.mux.HandleFunc("GET /admin/status", s.withAuth(s.status))
	s.mux.HandleFunc("POST /admin/checkin", s.withAuth(s.adminCheckin))
	s.mux.HandleFunc("GET /admin/checkin", s.withAuth(s.adminCheckinStatus))
	s.mux.HandleFunc("GET /admin/keys", s.withAuth(s.adminListKeys))
	s.mux.HandleFunc("POST /admin/keys", s.withAuth(s.adminCreateKey))
	s.mux.HandleFunc("DELETE /admin/keys", s.withAuth(s.adminDeleteKey))
	s.mux.HandleFunc("GET /admin/usage", s.withAuth(s.adminUsage))
	s.mux.HandleFunc("GET /admin/logs", s.withAuth(s.adminListLogs))
	s.mux.HandleFunc("POST /admin/reload", s.withAuth(s.adminReload))
	// MCP server（供豆包「个人 connector」接入；默认仅回环或需 mcp.token）
	s.mux.HandleFunc("POST /mcp", s.mcpHandler)
	s.mux.HandleFunc("GET /mcp", s.mcpHandler)
	s.mux.HandleFunc("POST /admin/cookie", s.withAuth(s.adminSetCookie))
	s.mux.HandleFunc("POST /admin/accounts/enable", s.withAuth(s.adminEnable))
	s.mux.HandleFunc("POST /admin/accounts/test", s.withAuth(s.adminTestAccount))
	s.mux.HandleFunc("DELETE /admin/accounts", s.withAuth(s.adminDelete))
	s.mux.HandleFunc("POST /admin/accounts/qr", s.withAuth(s.qrStart))
	s.mux.HandleFunc("GET /admin/accounts/qr", s.withAuth(s.qrPoll))
	s.mux.HandleFunc("/", s.notFound)
	return s
}

// ServeHTTP 实现 http.Handler：先处理 /v1/* 跨域预检，再分发路由。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.applyCORS(w, r) {
		return
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Server) applyCORS(w http.ResponseWriter, r *http.Request) bool {
	if (!strings.HasPrefix(r.URL.Path, "/v1/") && r.URL.Path != "/responses") || !s.cfg.CORSEnabled() {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	h := w.Header()
	h.Add("Vary", "Origin")
	allowed := ""
	for _, o := range s.cfg.CORS.AllowOrigins {
		o = strings.TrimSpace(o)
		if o == "*" {
			allowed = "*"
			break
		}
		if strings.EqualFold(strings.TrimRight(o, "/"), origin) {
			allowed = origin
			break
		}
	}
	preflight := r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != ""
	if allowed == "" {
		if preflight {
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		return false
	}
	h.Set("Access-Control-Allow-Origin", allowed)
	if !preflight {
		return false
	}
	reqHeaders := r.Header.Get("Access-Control-Request-Headers")
	if reqHeaders == "" {
		reqHeaders = "Authorization, Content-Type, X-API-Key, Anthropic-Version"
	}
	h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	h.Set("Access-Control-Allow-Headers", reqHeaders)
	h.Set("Access-Control-Max-Age", "86400")
	w.WriteHeader(http.StatusNoContent)
	return true
}

func isAnthropicPath(p string) bool { return strings.HasPrefix(p, "/v1/messages") }

func replyErr(w http.ResponseWriter, r *http.Request, status int, msg, code, typ string) {
	if isAnthropicPath(r.URL.Path) {
		writeAnthropicErr(w, status, msg)
		return
	}
	writeErr(w, status, msg, code, typ)
}

func (s *Server) notFound(w http.ResponseWriter, r *http.Request) {
	replyErr(w, r, http.StatusNotFound, "接口不存在或方法不支持: "+r.Method+" "+r.URL.Path, "not_found", "invalid_request_error")
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 1) 管理接口：
		//    - 若显式配置了 admin_token，所有来源（含本机回环）均必须校验令牌（防同机反代绕过）；
		//    - 未配置 admin_token 时，仅允许无代理转发头（X-Forwarded-For / X-Real-IP / Forwarded / CF-Connecting-IP）的直连本机回环访问。
		if strings.HasPrefix(r.URL.Path, "/admin/") {
			if s.cfg.AdminToken != "" {
				tok := bearerToken(r)
				gotSum := sha256.Sum256([]byte(tok))
				wantSum := sha256.Sum256([]byte(s.cfg.AdminToken))
				if subtle.ConstantTimeCompare(gotSum[:], wantSum[:]) == 1 {
					next(w, r)
					return
				}
				writeErr(w, http.StatusForbidden, "管理接口需要有效的 admin_token", "admin_token_required", "permission_error")
				return
			}
			hasProxyHdr := r.Header.Get("X-Forwarded-For") != "" ||
				r.Header.Get("X-Real-IP") != "" ||
				r.Header.Get("Forwarded") != "" ||
				r.Header.Get("CF-Connecting-IP") != ""
			if !hasProxyHdr {
				host, _, err := net.SplitHostPort(r.RemoteAddr)
				if err == nil {
					ip := net.ParseIP(host)
					if ip != nil && ip.IsLoopback() {
						next(w, r)
						return
					}
				}
			}
			writeErr(w, http.StatusForbidden, "管理接口仅限本机直连访问或配置 admin_token", "admin_local_only", "permission_error")
			return
		}

		// 2) 业务接口：校验分发密钥
		tok := bearerToken(r)
		if k, ok := lookupKey(tok); ok {
			ctx := context.WithValue(r.Context(), ctxKeyID, k.ID)
			ctx = context.WithValue(ctx, ctxKeyScope, apiKeyScopeHash(k.Key))
			next(w, r.WithContext(ctx))
			return
		}
		keyMu.RLock()
		empty := len(keysDB) == 0
		keyMu.RUnlock()
		if empty {
			replyErr(w, r, http.StatusUnauthorized, "尚未创建任何密钥，请在管理面板「密钥」页生成", "no_keys", "invalid_request_error")
			return
		}
		replyErr(w, r, http.StatusUnauthorized, "invalid api key", "invalid_api_key", "invalid_request_error")
	}
}

// bearerToken 从 Authorization（Bearer 大小写不敏感）/ x-api-key 取令牌。
func bearerToken(r *http.Request) string {
	t := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(t) >= 7 && strings.EqualFold(t[:7], "bearer ") {
		t = strings.TrimSpace(t[7:])
	}
	if t == "" {
		t = strings.TrimSpace(r.Header.Get("x-api-key"))
	}
	return t
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "accounts": s.pool.Len(), "healthy": s.pool.Healthy(),
		"uptime": int(time.Since(s.upAt).Seconds()),
	})
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"accounts": s.pool.Stats(), "healthy": s.pool.Healthy(), "total": s.pool.Len(),
	})
}

func (s *Server) modelEnabled(name string) bool { return s.modelsSnapshot().ModelEnabled(name) }

func (s *Server) modelItemFromSnap(snap *modelSnapshot, m string) map[string]any {
	item := map[string]any{"id": m, "object": "model", "created": s.upAt.Unix(), "owned_by": "doubao"}
	win := s.cfg.WorkMode.TotalWindow
	if mp, ok := snap.ModelParamFor(m, snap.ResolveModel(m)); ok && mp.TotalWindowSize != "" {
		win = mp.TotalWindowSize
	}
	if n, err := parseInt(win); err == nil && n > 0 {
		item["context_length"] = n
		item["max_tokens"] = n
	}
	return item
}

func (s *Server) models(w http.ResponseWriter, r *http.Request) {
	snap := s.modelsSnapshot()
	list := snap.ModelList()
	data := make([]map[string]any, 0, len(list))
	for _, m := range list {
		if !snap.ModelEnabled(m) {
			continue
		}
		data = append(data, s.modelItemFromSnap(snap, m))
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

func (s *Server) modelByID(w http.ResponseWriter, r *http.Request) {
	snap := s.modelsSnapshot()
	id := r.PathValue("id")
	for _, m := range snap.ModelList() {
		if m == id && snap.ModelEnabled(m) {
			writeJSON(w, http.StatusOK, s.modelItemFromSnap(snap, m))
			return
		}
	}
	writeErr(w, http.StatusNotFound, "模型不存在: "+id, "model_not_found", "invalid_request_error")
}

// estimateTokens 按输出字符 ÷1.7 估算 token。
func estimateTokens(s string) int {
	if s == "" {
		return 0
	}
	n := int(float64(utf8.RuneCountInString(s))/1.7 + 0.5)
	if n < 1 {
		return 1
	}
	return n
}

func estimatePromptTokens(msgs []doubao.Msg) int {
	total := 0
	for _, m := range msgs {
		total += estimateTokens(m.Text())
	}
	return total
}

const systemFingerprint = "fp_doubao2api"

type modelModifiers struct {
	displayModel   string
	baseModel      string
	effortOverride string
	thinkTag       bool
}

func (s *Server) isKnownModel(name string) bool {
	return s.modelsSnapshot().IsKnownModel(name)
}

func (s *Server) parseModelModifiers(rawModel string) modelModifiers {
	return s.modelsSnapshot().ParseModelModifiers(rawModel, s.cfg.ReasoningMode)
}

type chatDispatchOpts struct {
	displayModel  string
	baseModel     string
	effort        string
	thinkTag      bool
	maxTokens     int
	promptTokens  int
	includeUsage  bool
	tools         []doubao.ToolDef
	toolChoice    string
	started       time.Time
	snap          *modelSnapshot
	skipPostQuota bool
	emit          func(w http.ResponseWriter, r *http.Request, body io.Reader, convKey string, acct config.Account, opt chatDispatchOpts) (int, bool)
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			replyErr(w, r, http.StatusRequestEntityTooLarge, "请求体超过 32MB 上限", "request_too_large", "invalid_request_error")
		} else {
			replyErr(w, r, http.StatusBadRequest, "读取请求体失败: "+err.Error(), "bad_body", "invalid_request_error")
		}
		return nil, false
	}
	return raw, true
}

func (s *Server) shouldUseAgentBridge(req *doubao.ChatRequest, opt chatDispatchOpts) bool {
	useClientTools := len(opt.tools) > 0 && opt.toolChoice != "none"
	return opt.emit == nil && s.agentBridgeEnabled() && req.Stream && !useClientTools
}

func (s *Server) buildChatBody(req *doubao.ChatRequest, baseModel, modelKey, effort, convID, uk string, acct config.Account, images []doubao.UploadedImage, tools []doubao.ToolDef, toolChoice string) ([]byte, error) {
	return s.buildChatBodyWithBudget(s.modelsSnapshot(), req, baseModel, modelKey, effort, convID, uk, acct, images, tools, toolChoice, 0, false)
}

func (s *Server) buildChatBodyWithBudget(snap *modelSnapshot, req *doubao.ChatRequest, baseModel, modelKey, effort, convID, uk string, acct config.Account, images []doubao.UploadedImage, tools []doubao.ToolDef, toolChoice string, maxHistoryRunes int, agentTools bool) ([]byte, error) {
	if snap == nil {
		snap = s.modelsSnapshot()
	}
	memProfile, winSize := s.cfg.WorkMode.MemoryProfile, s.cfg.WorkMode.TotalWindow
	if mp, ok := snap.ModelParamFor(baseModel, modelKey); ok {
		if mp.MemoryProfile != "" {
			memProfile = mp.MemoryProfile
		}
		if mp.TotalWindowSize != "" {
			winSize = mp.TotalWindowSize
		}
	}
	devID := acct.DeviceID
	if devID == "" {
		devID = s.firstDeviceID()
	}
	return doubao.BuildBody(req, modelKey, doubao.BuildOptions{
		BotID:           s.cfg.WorkMode.BotID,
		ModeID:          s.cfg.WorkMode.ModeID,
		ReasoningEffort: effort,
		MemoryProfile:   memProfile,
		TotalWindow:     winSize,
		EnableSandbox:   s.cfg.WorkMode.EnableSandbox,
		Workspace:       s.cfg.WorkMode.Workspace,
		DeviceName:      hostname(),
		LocalAppID:      firstNonEmpty(acct.LocalAppID, "582478"),
		LocalDeviceID:   devID,
		WorkMode:        s.cfg.WorkMode.Enabled,
		ConversationID:  convID,
		UniqueKey:       uk,
		AgentTools:      agentTools,
		Flatten:         s.cfg.Upstream.FlattenHistory,
		MaxHistoryRunes: maxHistoryRunes,
		Images:          images,
		Tools:           tools,
		ToolChoice:      toolChoice,
	})
}

func formatAttemptReason(status int, errMsg string) string {
	switch {
	case strings.Contains(errMsg, "额度已用完"):
		return "额度用完"
	case strings.Contains(errMsg, "鉴权失败") || status == http.StatusUnauthorized || status == http.StatusForbidden:
		return "鉴权失效"
	case strings.Contains(errMsg, "限流") || status == http.StatusTooManyRequests:
		return "限流429"
	case strings.Contains(errMsg, "HTTP 502"):
		return "502"
	case strings.Contains(errMsg, "HTTP 503"):
		return "503"
	case strings.Contains(errMsg, "HTTP 504"):
		return "504"
	case strings.Contains(errMsg, "HTTP 500"):
		return "500"
	case strings.Contains(errMsg, "上游连接失败"):
		return "网络异常"
	case strings.Contains(errMsg, "图片上传失败"):
		return "图片上传失败"
	case strings.Contains(errMsg, "empty_response") || strings.Contains(errMsg, "没有返回内容"):
		return "空响应"
	case errMsg != "":
		return "异常"
	default:
		return ""
	}
}

func isTransient5xx(errMsg string) bool {
	return strings.Contains(errMsg, "HTTP 502") ||
		strings.Contains(errMsg, "HTTP 503") ||
		strings.Contains(errMsg, "HTTP 504")
}

// chatCompletions 主入口。
func (s *Server) chatCompletions(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	var req doubao.ChatRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON: "+err.Error(), "bad_json", "invalid_request_error")
		return
	}
	if req.MaxTokens < 0 || req.MaxCompletionTokens < 0 {
		writeErr(w, http.StatusBadRequest, "max_tokens / max_completion_tokens 不能为负数", "bad_request", "invalid_request_error")
		return
	}
	effMaxTokens := req.MaxCompletionTokens
	if effMaxTokens == 0 {
		effMaxTokens = req.MaxTokens
	}
	snap := s.modelsSnapshot()
	mod := snap.ParseModelModifiers(req.Model, s.cfg.ReasoningMode)
	if !snap.ModelEnabled(mod.baseModel) {
		writeErr(w, http.StatusNotFound, "模型已停用: "+mod.displayModel, "model_disabled", "invalid_request_error")
		return
	}
	if req.Model == "" {
		req.Model = mod.displayModel
	}
	effort := normalizeEffort(req.ReasoningEffort)
	if effort == "" {
		effort = mod.effortOverride
	}
	effort = snap.ResolveEffort(mod.baseModel, snap.ResolveModel(mod.baseModel), effort, s.cfg.WorkMode.ReasoningEffort)

	s.dispatchChat(w, r, &req, raw, chatDispatchOpts{
		displayModel: mod.displayModel,
		baseModel:    mod.baseModel,
		effort:       effort,
		thinkTag:     mod.thinkTag,
		maxTokens:    effMaxTokens,
		promptTokens: estimatePromptTokens(req.Messages),
		includeUsage: req.StreamOpts != nil && req.StreamOpts.IncludeUsage,
		tools:        doubao.ConvertOpenAITools(req.Tools),
		toolChoice:   doubao.ParseToolChoice(req.ToolChoice),
		started:      started,
		snap:         snap,
	})
}

// dispatchChat 统一选号、换号重试与在途计数（供 OpenAI /v1/chat/completions 与 Anthropic /v1/messages 共用）。
func (s *Server) dispatchChat(w http.ResponseWriter, r *http.Request, req *doubao.ChatRequest, raw []byte, opt chatDispatchOpts) {
	snap := opt.snap
	if snap == nil {
		snap = s.modelsSnapshot()
	}
	modelKey := snap.ResolveModel(opt.baseModel)
	scope := apiKeyScopeFrom(r.Context())
	if scope == "" {
		scope = apiKeyFrom(r.Context())
	}
	convKey := scopedConversationKey(scope, req, raw)
	st := s.getConv(convKey)

	useAgentBridge := s.shouldUseAgentBridge(req, opt)

	// 先校验请求体合法性，避免参数错误时被吞成 503
	probeBody, err := s.buildChatBodyWithBudget(snap, req, opt.baseModel, modelKey, opt.effort, "", "probe", config.Account{}, nil, opt.tools, opt.toolChoice, 0, useAgentBridge)
	if err != nil {
		replyErr(w, r, http.StatusBadRequest, err.Error(), "bad_request", "invalid_request_error")
		return
	}

	// 若消息中包含图片，优先仅准备本轮新增图片；
	// 复用已有上游会话（st.ConversationID != ""）时不提前拉取全部历史图片，避免多轮累计 >10 张或旧外链过期误报 400；
	// 仅在新建会话或切号建新会话时才按需准备历史图片（超上限时保留最新 MaxImagesPerRequest 张）。
	allImgRefs := doubao.ExtractImageRefs(req.Messages, false)
	lastImgRefs := doubao.ExtractImageRefs(req.Messages, true)
	var allImgInputs, lastImgInputs []doubao.ImageInput
	allImgsPrepared := false
	if len(lastImgRefs) > 0 {
		lastImgInputs, err = doubao.PrepareImageInputs(r.Context(), s.imageHTTP, lastImgRefs)
		if err != nil {
			replyErr(w, r, http.StatusBadRequest, err.Error(), "invalid_image", "invalid_request_error")
			return
		}
		if len(lastImgRefs) == len(allImgRefs) {
			allImgInputs = lastImgInputs
			allImgsPrepared = true
		}
	}
	if st.ConversationID == "" && len(allImgRefs) > 0 && !allImgsPrepared {
		allImgInputs, err = doubao.PrepareImageInputs(r.Context(), s.imageHTTP, allImgRefs)
		if err != nil {
			replyErr(w, r, http.StatusBadRequest, err.Error(), "invalid_image", "invalid_request_error")
			return
		}
		allImgsPrepared = true
	}

	large := s.cfg.Pool.LargeRequestBytes > 0 && len(probeBody) >= s.cfg.Pool.LargeRequestBytes
	maxAttempts := s.pool.Len()
	if maxAttempts > 8 {
		maxAttempts = 8
	}
	tried := map[string]bool{}
	var triedOrder []string
	lastMsg := ""
	maxHistoryRunes := doubao.DefaultMaxHistoryRunes
	lastTransientAcct := ""
	retriedSameAcct := false

	for i := 0; i < maxAttempts+1; i++ {
		var name string
		sameAcctRetry := false
		if i < maxAttempts {
			h := s.pickKey(convKey, st.Account, large, tried)
			if h != nil {
				name = h.Name()
			}
		}
		// 若全池已无其他可用账号，且上一次失败是偶发上游 502/503/504，
		// 退避短暂等待并收紧历史预算后对同一账号再兜底重试 1 次。
		if name == "" {
			if !retriedSameAcct && lastTransientAcct != "" {
				retriedSameAcct = true
				sameAcctRetry = true
				name = lastTransientAcct
				if maxHistoryRunes > doubao.CompactRetryHistoryRunes {
					maxHistoryRunes = doubao.CompactRetryHistoryRunes
				}
				delay := s.getTransientRetryDelay()
				logf("transient_5xx_retry acct=%s delay=%s max_history=%d", name, delay, maxHistoryRunes)
				timer := time.NewTimer(delay)
				select {
				case <-r.Context().Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			} else {
				break
			}
		}

		tried[name] = true
		entryLabel := name
		if sameAcctRetry {
			entryLabel = name + "(重试)"
		}
		triedOrder = append(triedOrder, entryLabel)
		entryIdx := len(triedOrder) - 1

		acct, ok := s.account(name)
		if !ok {
			triedOrder[entryIdx] = name + "(缺失)"
			s.pool.NoteAuthFailure(name, "account missing")
			continue
		}
		if large && !sameAcctRetry {
			s.pool.NoteLarge(name)
		}

		// 只有命中创建该会话的原账号时才复用 conversation_id；换号必须新建会话并压平历史
		convID := ""
		if st.ConversationID != "" && (st.Account == "" || st.Account == acct.Name) {
			convID = st.ConversationID
		}
		uk := newUUID()

		var uploadedImgs []doubao.UploadedImage
		imgsToUpload := lastImgInputs
		if convID == "" && len(allImgRefs) > 0 {
			if !allImgsPrepared {
				refs := allImgRefs
				if len(refs) > doubao.MaxImagesPerRequest {
					refs = refs[len(refs)-doubao.MaxImagesPerRequest:]
				}
				allImgInputs, err = doubao.PrepareImageInputs(r.Context(), s.imageHTTP, refs)
				if err != nil {
					// 切号重建会话时若历史旧图链接失效，降级为仅携带本轮图片（若本轮无图则继续纯文本压平历史）
					logf("history_image_fallback acct=%s err=%v", acct.Name, err)
					allImgInputs = lastImgInputs
				}
				allImgsPrepared = true
			}
			imgsToUpload = allImgInputs
		}
		if len(imgsToUpload) > 0 {
			uploadedImgs, err = s.uploadImagesForAccount(r.Context(), acct, imgsToUpload)
			if err != nil {
				logf("image_upload_error acct=%s err=%v", acct.Name, err)
				lastMsg = "图片上传失败: " + err.Error()
				triedOrder[entryIdx] = name + "(图片上传失败)"
				if strings.Contains(err.Error(), "710012001") || strings.Contains(err.Error(), "HTTP 401") || strings.Contains(err.Error(), "HTTP 403") {
					s.pool.NoteAuthFailure(acct.Name, "image_upload auth error")
				}
				continue
			}
		}

		body, err := s.buildChatBodyWithBudget(snap, req, opt.baseModel, modelKey, opt.effort, convID, uk, acct, uploadedImgs, opt.tools, opt.toolChoice, maxHistoryRunes, useAgentBridge)
		if err != nil {
			replyErr(w, r, http.StatusBadRequest, err.Error(), "bad_request", "invalid_request_error")
			return
		}

		reqWithLog := withAccountLog(r, strings.Join(triedOrder, " → "))
		s.pool.Acquire(name)
		status, retry, errMsg := s.forward(w, reqWithLog, req, body, acct, convKey, uk, opt)
		s.pool.Release(name)

		if errMsg != "" {
			lastMsg = errMsg
		}
		if status == http.StatusOK {
			s.pool.NoteSuccess(name)
			s.pool.BindSticky(convKey, name)
			return
		}
		if reason := formatAttemptReason(status, errMsg); reason != "" {
			if sameAcctRetry {
				triedOrder[entryIdx] = name + "(重试:" + reason + ")"
			} else {
				triedOrder[entryIdx] = name + "(" + reason + ")"
			}
		}
		if retry {
			if isTransient5xx(errMsg) {
				lastTransientAcct = name
				if convID == "" && maxHistoryRunes > doubao.CompactRetryHistoryRunes {
					maxHistoryRunes = doubao.CompactRetryHistoryRunes
				}
			}
			continue
		}
		if status != http.StatusOK && status != 0 {
			s.recordRequestLog(RequestLog{
				Model:     opt.displayModel,
				Account:   strings.Join(triedOrder, " → "),
				Status:    status,
				LatencyMs: int(time.Since(opt.started) / time.Millisecond),
				Conv:      formatConvLabel(convKey, r.URL.Path),
				Endpoint:  r.URL.Path,
				Error:     lastMsg,
			})
		}
		return
	}

	if lastMsg == "" {
		lastMsg = "所有豆包账号均不可用"
	}
	logf("failed model=%s tried=%d msg=%s", modelKey, len(tried), lastMsg)
	s.recordRequestLog(RequestLog{
		Model:     opt.displayModel,
		Account:   strings.Join(triedOrder, " → "),
		Status:    http.StatusServiceUnavailable,
		LatencyMs: int(time.Since(opt.started) / time.Millisecond),
		Conv:      formatConvLabel(convKey, r.URL.Path),
		Endpoint:  r.URL.Path,
		Error:     lastMsg,
	})
	replyErr(w, r, http.StatusServiceUnavailable, lastMsg, "no_available_account", "api_error")
}

// doUpstreamPost 发向上游 /chat/completion 并统一做错误分级（401/403 停用、429 冷却、5xx 短冷却）。
func (s *Server) doUpstreamPost(ctx context.Context, w http.ResponseWriter, r *http.Request, body []byte, acct config.Account) (*http.Response, int, bool, string) {
	target, err := s.buildURL(acct)
	if err != nil {
		logf("build_url_error acct=%s err=%v", acct.Name, err)
		return nil, 0, true, "构造上游 URL 失败: " + err.Error()
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, 0, true, err.Error()
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Accept", "*/*")
	hreq.Header.Set("agw-js-conv", "str, str")
	hreq.Header.Set("last-event-id", "undefined")
	hreq.Header.Set("x-flow-trace", "04-0000000000000000000000000000000-0000000000000000-01")
	hreq.Header.Set("User-Agent", s.cfg.Upstream.UserAgent)
	hreq.Header.Set("Referer", "https://www.doubao.com/")
	hreq.Header.Set("Cookie", acct.Cookie)
	if csrf := extractCookieValue(acct.Cookie, "passport_csrf_token"); csrf != "" {
		hreq.Header.Set("X-Tt-Passport-Csrf-Token", csrf)
	}

	resp, err := s.streamClientFor(acct).Do(hreq)
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, false, ""
		}
		logf("net_error acct=%s err=%v", acct.Name, err)
		s.pool.NoteOverload(acct.Name)
		return nil, 0, true, "上游连接失败: " + err.Error()
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		msg := strings.TrimSpace(string(raw))
		logf("upstream_error acct=%s status=%d body=%s", acct.Name, resp.StatusCode, truncate(msg, 200))
		switch {
		case resp.StatusCode == 401 || resp.StatusCode == 403:
			s.pool.NoteAuthFailure(acct.Name, truncate(msg, 120))
			return nil, 0, true, fmt.Sprintf("账号 %s 鉴权失败 (HTTP %d)", acct.Name, resp.StatusCode)
		case resp.StatusCode == 429:
			s.pool.NoteRateLimit(acct.Name, parseRetryAfter(resp.Header.Get("Retry-After")))
			return nil, 0, true, fmt.Sprintf("账号 %s 触发限流 (HTTP 429)", acct.Name)
		case resp.StatusCode >= 500:
			s.pool.NoteOverload(acct.Name)
			return nil, 0, true, fmt.Sprintf("上游服务异常 (HTTP %d)", resp.StatusCode)
		}
		replyErr(w, r, resp.StatusCode, msg, "upstream_error", "api_error")
		return nil, resp.StatusCode, false, msg
	}
	return resp, http.StatusOK, false, ""
}

// forward 单次转发；返回 (httpStatus, 是否可换号重试, 错误摘要)。
func (s *Server) forward(w http.ResponseWriter, r *http.Request, req *doubao.ChatRequest,
	body []byte, acct config.Account, convKey, uk string, opt chatDispatchOpts) (int, bool, string) {

	if s.shouldUseAgentBridge(req, opt) {
		return s.forwardAgentWithTools(w, r, req, body, acct, convKey, uk, opt)
	}

	ctx, cancel := context.WithCancel(r.Context())
	resp, st, retry, errMsg := s.doUpstreamPost(ctx, w, r, body, acct)
	if resp == nil {
		cancel()
		return st, retry, errMsg
	}
	// 先 cancel() 再 Close()，避免提前截断（如 max_tokens / max_output_tokens）或写失败时 HTTP/1.1 Close 阻塞
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()

	streamBody, quotaMsg := peekStreamForQuota(resp.Body)
	if quotaMsg != "" {
		if s.applyQuotaDecision(ctx, acct, convKey, quotaMsg) {
			return http.StatusTooManyRequests, true, fmt.Sprintf("账号 %s 额度已用完（%s）", acct.Name, truncate(quotaMsg, 80))
		}
		// 经可信额度接口确认仍有余量（或非官方横幅），按普通响应原样重放，不再在流结束后重复查表
		opt.skipPostQuota = true
	}

	if opt.emit != nil {
		code, rt := opt.emit(w, r, streamBody, convKey, acct, opt)
		return code, rt, ""
	}
	if req.Stream {
		code, rt := s.streamOut(w, r, streamBody, convKey, acct.Name, opt)
		return code, rt, ""
	}
	code, rt := s.wholeOut(w, r, streamBody, convKey, req, acct.Name, opt)
	return code, rt, ""
}

// sink 把 SSE 事件转发到 channel；done 关闭后不再阻塞写端（防止提前截断/断连泄漏协程）。
type sink struct {
	ch     chan ev
	done   <-chan struct{}
	final  strings.Builder
	reason strings.Builder
}

type ev struct {
	kind    int
	text    string
	conv    string
	section string
	endType int
	brief   string
}

const (
	evText = iota + 1
	evReason
	evConv
	evFinish
)

func (s *sink) send(e ev) {
	if s.done == nil {
		s.ch <- e
		return
	}
	select {
	case s.ch <- e:
	case <-s.done:
	}
}

func (s *sink) OnText(t string)                    { s.final.WriteString(t); s.send(ev{kind: evText, text: t}) }
func (s *sink) OnReasoning(t string)               { s.reason.WriteString(t); s.send(ev{kind: evReason, text: t}) }
func (s *sink) OnConversation(c, sec string)       { s.send(ev{kind: evConv, conv: c, section: sec}) }
func (s *sink) OnFinish(endType int, brief string) { s.send(ev{kind: evFinish, endType: endType, brief: brief}) }

// streamOut OpenAI 流式输出（首帧 role / model / system_fingerprint / 可选 <think> / include_usage）。
func (s *Server) streamOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey, acct string, opt chatDispatchOpts) (int, bool) {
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
			if r.Context().Err() == nil {
				logf("pump_error acct=%s err=%v", acct, err)
			}
		}
	}()

	id := "chatcmpl-" + shortHash(convKey+newUUID())
	created := time.Now().Unix()
	hb := time.Duration(s.cfg.Upstream.HeartbeatSeconds) * time.Second
	ticker := time.NewTicker(hb)
	defer ticker.Stop()

	wrote := false
	sawRawText := false
	sawFinish := false
	thinkOpened := false
	finishReason := "stop"
	maxRunes := maxRunesForTokens(opt.maxTokens)
	usedRunes := 0
	hitMaxTokens := false
	var emittedText, emittedReason strings.Builder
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

	closeThink := func() {
		if thinkOpened {
			thinkOpened = false
			writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": "\n</think>\n\n"}, nil, nil)
		}
	}

	writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"role": "assistant", "content": ""}, nil, nil)

	for !hitMaxTokens {
		select {
		case <-r.Context().Done():
			logf("client_gone acct=%s elapsed=%s", acct, time.Since(opt.started).Round(time.Millisecond))
			return 0, false
		case <-ticker.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return 0, false
			}
			if fl != nil {
				fl.Flush()
			}
		case e, ok := <-sk.ch:
			if !ok {
				if r.Context().Err() != nil {
					logf("client_gone acct=%s elapsed=%s", acct, time.Since(opt.started).Round(time.Millisecond))
					return 0, false
				}
				if pumpErr != nil || !sawFinish {
					errMsg := "上游流未收到结束事件即关闭 (unexpected EOF)"
					if pumpErr != nil {
						errMsg = "上游流式传输中断: " + pumpErr.Error()
					} else {
						logf("pump_eof_without_finish acct=%s proto=openai stream=true", acct)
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
					s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusBadGateway, latMs)
					s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusBadGateway, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path, Error: errMsg})
					return http.StatusBadGateway, false
				}
				goto streamDone
			}
			switch e.kind {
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
					closeThink()
					wrote = true
					emittedText.WriteString(part)
					writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": part}, nil, nil)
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
							writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": "<think>\n"}, nil, nil)
						}
						writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": part}, nil, nil)
					} else {
						writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"reasoning_content": part}, nil, nil)
					}
				}
				if cut {
					hitMaxTokens = true
				}
			case evConv:
				s.setConv(convKey, e.conv, e.section, acct)
			case evFinish:
				sawFinish = true
				if e.brief != "" && !wrote && !sawRawText {
					chunk := e.brief
					if toolFilter != nil {
						chunk = toolFilter.Feed(chunk)
					}
					part, cut := applyBudget(chunk)
					if part != "" {
						closeThink()
						wrote = true
						emittedText.WriteString(part)
						writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": part}, nil, nil)
					}
					if cut {
						hitMaxTokens = true
					}
				}
			}
		}
	}

streamDone:
	closeThink()
	var rawToolCalls []doubao.ParsedToolCall
	var toolCalls []doubao.ParsedToolCall
	if toolFilter != nil && !hitMaxTokens {
		rem, calls := toolFilter.Flush()
		if rem != "" {
			part, cut := applyBudget(rem)
			if part != "" {
				wrote = true
				emittedText.WriteString(part)
				writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": part}, nil, nil)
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
	fullText := emittedText.String()
	reasonStr := emittedReason.String()
	if len(toolCalls) > 0 {
		for idx, tc := range toolCalls {
			writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{
				"tool_calls": []any{map[string]any{
					"index": idx,
					"id":    tc.ID,
					"type":  "function",
					"function": map[string]any{
						"name":      tc.Name,
						"arguments": string(tc.Arguments),
					},
				}},
			}, nil, nil)
		}
	} else if !wrote && fullText == "" && reasonStr == "" && !hitMaxTokens {
		writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{"content": "(空响应)"}, nil, nil)
	}
	if hitMaxTokens {
		finishReason = "length"
	} else if len(toolCalls) > 0 {
		finishReason = "tool_calls"
	}
	writeOpenAIChunk(w, fl, id, created, opt.displayModel, map[string]any{}, &finishReason, nil)
	if opt.includeUsage {
		compTok := estimateTokens(fullText + reasonStr + toolCallsPayloadText(toolCalls))
		if hitMaxTokens && opt.maxTokens > 0 {
			if att := estimateTokens(fullText + reasonStr + toolCallsPayloadText(rawToolCalls)); att > compTok {
				compTok = att
			}
			if compTok > opt.maxTokens {
				compTok = opt.maxTokens
			}
		}
		writeOpenAIChunk(w, fl, id, created, opt.displayModel, nil, nil, map[string]any{
			"prompt_tokens":     opt.promptTokens,
			"completion_tokens": compTok,
			"total_tokens":      opt.promptTokens + compTok,
		})
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
	chars := utf8.RuneCountInString(fullText)
	if chars == 0 && len(toolCalls) == 0 && reasonStr == "" && !hitMaxTokens {
		s.deleteConv(convKey)
	}
	postQuota := false
	if !opt.skipPostQuota {
		postQuota = s.checkPostStreamQuota(r.Context(), acct, convKey, fullText, reasonStr)
	}
	logf("ok acct=%s model=%s stream=true finish=%s latency=%s chars=%d", acct, opt.displayModel, finishReason, time.Since(opt.started).Round(time.Millisecond), chars)
	latMs := int(time.Since(opt.started) / time.Millisecond)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false
	}
	return http.StatusOK, false
}

// wholeOut 非流式输出（保留 SSE_ACK 会话复用、输出 reasoning_content / <think> 与估算 usage）。
func (s *Server) wholeOut(w http.ResponseWriter, r *http.Request, body io.Reader, convKey string, req *doubao.ChatRequest, acct string, opt chatDispatchOpts) (int, bool) {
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
		writeErr(w, http.StatusBadGateway, "上游流读取失败: "+err.Error(), "upstream_stream_error", "api_error")
		return http.StatusBadGateway, false
	}
	if !sawFinish {
		logf("pump_eof_without_finish acct=%s proto=openai stream=false", acct)
		writeErr(w, http.StatusBadGateway, "上游流未收到结束事件即关闭 (unexpected EOF)", "upstream_stream_error", "api_error")
		return http.StatusBadGateway, false
	}
	rawText := sk.final.String()
	if rawText == "" {
		rawText = briefFallback
	}
	rawReason := sk.reason.String()
	if rawText == "" && rawReason == "" {
		writeErr(w, http.StatusBadGateway, "上游没有返回内容", "empty_response", "api_error")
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
	finishReason := "stop"
	if maxRunes := maxRunesForTokens(opt.maxTokens); maxRunes > 0 {
		rem := maxRunes
		rPart, rUsed, rCut := takeRunes(reasoning, rem)
		reasoning = rPart
		rem -= rUsed
		if rCut {
			text = ""
			toolCalls = nil
			finishReason = "length"
		} else {
			tPart, tUsed, tCut := takeRunes(text, rem)
			text = tPart
			rem -= tUsed
			if tCut {
				toolCalls = nil
				finishReason = "length"
			} else if len(rawCalls) > 0 {
				var tcCut bool
				toolCalls, _, tcCut = filterToolCallsByBudget(rawCalls, maxRunes, maxRunes-rem)
				if tcCut {
					finishReason = "length"
				}
			}
		}
	}
	msg := map[string]any{"role": "assistant", "content": text}
	if len(toolCalls) > 0 {
		if finishReason != "length" {
			finishReason = "tool_calls"
		}
		if text == "" {
			msg["content"] = nil
		}
		tcs := make([]any, 0, len(toolCalls))
		for _, tc := range toolCalls {
			tcs = append(tcs, map[string]any{
				"id":   tc.ID,
				"type": "function",
				"function": map[string]any{
					"name":      tc.Name,
					"arguments": string(tc.Arguments),
				},
			})
		}
		msg["tool_calls"] = tcs
	}
	if reasoning != "" {
		if opt.thinkTag {
			msg["content"] = "<think>\n" + reasoning + "\n</think>\n\n" + text
		} else {
			msg["reasoning_content"] = reasoning
		}
	}
	compTok := estimateTokens(text + reasoning + toolCallsPayloadText(toolCalls))
	if finishReason == "length" && opt.maxTokens > 0 {
		if att := estimateTokens(extractedText + rawReason + toolCallsPayloadText(rawCalls)); att > compTok {
			compTok = att
		}
		if compTok > opt.maxTokens {
			compTok = opt.maxTokens
		}
	}
	resp := map[string]any{
		"id":                 "chatcmpl-" + shortHash(convKey+newUUID()),
		"object":             "chat.completion",
		"created":            time.Now().Unix(),
		"model":              opt.displayModel,
		"system_fingerprint": systemFingerprint,
		"choices": []any{map[string]any{
			"index":         0,
			"message":       msg,
			"finish_reason": finishReason,
		}},
		"usage": map[string]any{
			"prompt_tokens":     opt.promptTokens,
			"completion_tokens": compTok,
			"total_tokens":      opt.promptTokens + compTok,
		},
	}
	if acct != "" {
		w.Header().Set("X-Doubao-Account", acct)
	}
	writeJSON(w, http.StatusOK, resp)
	chars := utf8.RuneCountInString(text)
	postQuota := false
	if !opt.skipPostQuota {
		postQuota = s.checkPostStreamQuota(r.Context(), acct, convKey, rawText, rawReason)
	}
	latMs := int(time.Since(opt.started) / time.Millisecond)
	logf("ok acct=%s model=%s stream=false finish=%s latency=%s chars=%d", acct, opt.displayModel, finishReason, time.Since(opt.started).Round(time.Millisecond), chars)
	s.recordUsage(apiKeyFrom(r.Context()), opt.displayModel, chars, http.StatusOK, latMs)
	s.recordRequestLog(RequestLog{Model: opt.displayModel, Account: accountLogFor(r.Context(), acct), Status: http.StatusOK, LatencyMs: latMs, Chars: chars, Conv: formatConvLabel(convKey, r.URL.Path), Endpoint: r.URL.Path})
	if postQuota {
		return 0, false
	}
	return http.StatusOK, false
}

// buildURL 拼上游 URL（基础参数 + 账号参数 + 签名）。
func (s *Server) buildURL(acct config.Account) (string, error) {
	u, err := url.Parse(s.cfg.Upstream.ChatURL)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for k, v := range s.cfg.Upstream.Query {
		if _, exists := q[k]; !exists {
			q.Set(k, v)
		}
	}
	dev := acct.DeviceID
	if dev == "" {
		dev = shortHash(acct.Cookie)
	}
	if acct.LocalAppID == "497858" {
		q.Set("aid", "497858")
		q.Set("real_aid", "497858")
		q.Set("web_platform", "browser")
		q.Set("doubao_device_platform", "web")
		q.Del("client_platform")
		q.Del("runtime")
		q.Del("runtime_version")
	}
	q.Set("device_id", dev)
	fp := extractCookieValue(acct.Cookie, "s_v_web_id")
	if fp == "" {
		fp = "verify_" + dev
	}
	q.Set("fp", fp)
	q.Set("tea_uuid", dev)
	if acct.WebID != "" {
		q.Set("web_id", acct.WebID)
	} else {
		q.Set("web_id", dev)
	}
	q.Set("web_tab_id", newUUID())
	u.RawQuery = q.Encode()

	if cmd := s.cfg.Upstream.SignCommand; cmd != "" {
		sig, err := runSign(cmd, u.String())
		if err != nil {
			logf("sign_error err=%v", err)
		} else if sig != "" {
			qq := u.Query()
			qq.Set("a_bogus", sig)
			u.RawQuery = qq.Encode()
		}
	} else if s.cfg.Upstream.ABogus != "" {
		qq := u.Query()
		qq.Set("a_bogus", s.cfg.Upstream.ABogus)
		u.RawQuery = qq.Encode()
	}
	return u.String(), nil
}

// account 加锁读取账号，避免热更新时并发读写 map 触发运行时崩溃。
func (s *Server) account(name string) (config.Account, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.accs[name]
	return a, ok
}

// firstDeviceID 取任一账号的 device_id（请求体 agent_task_param.local_device_id 兜底）。
func (s *Server) firstDeviceID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.accs {
		if a.DeviceID != "" {
			return a.DeviceID
		}
	}
	return ""
}

// pickKey 会话归属账号 → 粘性账号 → 池策略（最少在途 + 最久未用）。
func (s *Server) pickKey(conv, preferred string, large bool, tried map[string]bool) *pool.Handle {
	if preferred != "" && !tried[preferred] {
		if h := s.pool.PickBySticky(preferred, large); h != nil {
			return h
		}
	}
	if name, ok := s.pool.ResolveSticky(conv); ok && !tried[name] {
		if h := s.pool.PickBySticky(name, large); h != nil {
			return h
		}
		s.pool.UnbindSticky(conv)
	}
	return s.pool.Pick(tried, large)
}

// 会话状态（使用独立 convMu + 硬上限淘汰，防止高并发大表扫描阻塞账号读写）
func (s *Server) getConv(k string) convState {
	if k == "" {
		return convState{}
	}
	s.convMu.Lock()
	defer s.convMu.Unlock()
	st, ok := s.convs[k]
	if ok && time.Since(st.at) > convTTL {
		delete(s.convs, k)
		return convState{}
	}
	return st
}

func (s *Server) setConv(k, conv, section, account string) {
	if k == "" || conv == "" {
		return
	}
	now := time.Now()
	s.convMu.Lock()
	defer s.convMu.Unlock()
	s.convs[k] = convState{ConversationID: conv, SectionID: section, Account: account, at: now}
	const maxConvs = 5000
	if len(s.convs) > maxConvs {
		for key, v := range s.convs {
			if now.Sub(v.at) > time.Hour {
				delete(s.convs, key)
			}
		}
		// 若 1 小时内活跃会话仍超上限，淘汰最久未更新的条目，确保内存有界
		if len(s.convs) > maxConvs {
			type pair struct {
				k  string
				at time.Time
			}
			all := make([]pair, 0, len(s.convs))
			for key, v := range s.convs {
				if key == k {
					continue
				}
				all = append(all, pair{k: key, at: v.at})
			}
			// 删除最老的超出部分 + 1000 缓冲，避免每次请求都全表扫描
			need := len(s.convs) - (maxConvs - 1000)
			if need > len(all) {
				need = len(all)
			}
			for i := 0; i < need; i++ {
				minIdx := i
				for j := i + 1; j < len(all); j++ {
					if all[j].at.Before(all[minIdx].at) {
						minIdx = j
					}
				}
				all[i], all[minIdx] = all[minIdx], all[i]
				delete(s.convs, all[i].k)
			}
		}
	}
}

func (s *Server) deleteConv(k string) {
	s.convMu.Lock()
	delete(s.convs, k)
	s.convMu.Unlock()
}

// ---------- 输出辅助 ----------

func writeOpenAIChunk(w http.ResponseWriter, fl http.Flusher, id string, created int64, model string,
	delta map[string]any, finish *string, usage map[string]any) {
	chunk := map[string]any{
		"id":                 id,
		"object":             "chat.completion.chunk",
		"created":            created,
		"model":              model,
		"system_fingerprint": systemFingerprint,
	}
	if usage != nil {
		chunk["choices"] = []any{}
		chunk["usage"] = usage
	} else {
		chunk["choices"] = []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}
	}
	b, _ := json.Marshal(chunk)
	_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
	if fl != nil {
		fl.Flush()
	}
}

func writeChunkModel(w http.ResponseWriter, fl http.Flusher, id string, created int64, model string, delta map[string]any, finish *string) {
	writeOpenAIChunk(w, fl, id, created, model, delta, finish, nil)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg, code, typ string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": code}})
}

func logf(format string, args ...any) { log.Printf(format, args...) }

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

// newUUID 密码学随机 UUIDv4（修复时间戳移位在并发下重复的问题）。
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}

func hostname() string { return "USER" }

func runSign(cmd, target string) (string, error) {
	c := exec.Command("sh", "-c", cmd)
	c.Stdin = strings.NewReader(target)
	out, err := c.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if d, err := time.ParseDuration(v + "s"); err == nil {
		return d
	}
	return 0
}

// truncate 按字节截断但不切断 UTF-8 字符。
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}

// scopedConversationKey 按鉴权后的 API 密钥 ID 隔离会话状态与粘性选号，防止不同密钥复用彼此的上游会话。
func scopedConversationKey(tenantID string, req *doubao.ChatRequest, raw []byte) string {
	base := conversationKey(req, raw)
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return base
	}
	return "k:" + tenantID + "|" + base
}

// conversationKey 会话键：metadata.conversation_id → user → 首条消息哈希。
func conversationKey(req *doubao.ChatRequest, raw []byte) string {
	if req.Metadata != nil {
		for _, k := range []string{"conversation_id", "conversationId", "session_id"} {
			if v, ok := req.Metadata[k].(string); ok && v != "" {
				return "c:" + v
			}
		}
	}
	if req.User != "" {
		return "u:" + req.User
	}
	for _, m := range req.Messages {
		if m.Role == "user" {
			basis := []byte(m.Text())
			if len(basis) == 0 && len(m.Content) > 0 {
				basis = m.Content
			}
			sum := sha256.Sum256(basis)
			return "h:" + hex.EncodeToString(sum[:12])
		}
	}
	sum := sha256.Sum256(raw)
	return "r:" + hex.EncodeToString(sum[:12])
}

// effortOr 请求级 reasoning_effort 优先，缺省用配置值。
func effortOr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

// normalizeEffort 兼容 OpenAI/中文/上游档位 → 豆包工作真实档位码：8=自动 3=低 4=中 5=高 6=极高 7=最高（0=关闭思考）。
func normalizeEffort(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "":
		return ""
	case "none", "off", "disabled", "0":
		return "0"
	case "auto", "自动", "8":
		return "8"
	case "minimal", "low", "低", "1", "3":
		return "3"
	case "medium", "中", "2", "4":
		return "4"
	case "high", "高", "5":
		return "5"
	case "xhigh", "极高", "6":
		return "6"
	case "max", "maximum", "最高", "7":
		return "7"
	}
	return ""
}

func (s *Server) resolveEffortForModel(baseModel, modelKey, requested string) string {
	return s.modelsSnapshot().ResolveEffort(baseModel, modelKey, requested, s.cfg.WorkMode.ReasoningEffort)
}

func extractCookieValue(cookie, key string) string {
	for _, part := range strings.Split(cookie, ";") {
		part = strings.TrimSpace(part)
		if k, v, ok := strings.Cut(part, "="); ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// modelParamFor 查某模型的上下文参数（先按请求名，再按 model_item_key）。
func (s *Server) modelParamFor(modelName, modelKey string) (config.ModelParam, bool) {
	return s.modelsSnapshot().ModelParamFor(modelName, modelKey)
}

// adminModels 模型清单（管理面板用）：含豆包 key、item_id、上下文、倍率。
func (s *Server) adminModels(w http.ResponseWriter, r *http.Request) {
	snap := s.modelsSnapshot()
	list := snap.ModelList()
	out := make([]map[string]any, 0, len(list))
	for _, name := range list {
		p, _ := snap.ModelParamFor(name, "")
		win := s.cfg.WorkMode.TotalWindow
		if p.TotalWindowSize != "" {
			win = p.TotalWindowSize
		}
		item := map[string]any{
			"id":               name,
			"model_item_key":   snap.ResolveModel(name),
			"item_id":          p.ItemID,
			"memory_profile":   p.MemoryProfile,
			"context_length":   atoiSafe(win),
			"ratio":            p.Ratio,
			"display":          firstNonEmpty(p.Display, name),
			"reasoning_levels": p.ReasoningLevels,
			"default_effort":   p.DefaultEffort,
			"enabled":          snap.ModelEnabled(name),
			"is_default":       name == snap.DefaultModel(),
		}
		out = append(out, item)
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": out, "total": len(out),
		"default_model": snap.DefaultModel()})
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func atoiSafe(s string) int {
	n, err := parseInt(s)
	if err != nil {
		return 0
	}
	return n
}

func (s *Server) uploadImagesForAccount(ctx context.Context, acct config.Account, imgs []doubao.ImageInput) ([]doubao.UploadedImage, error) {
	fullURL, err := s.buildURL(acct)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(fullURL)
	if err != nil {
		return nil, err
	}
	opt := doubao.UploadOptions{
		BaseURL:   u.Scheme + "://" + u.Host,
		RawQuery:  u.RawQuery,
		Cookie:    acct.Cookie,
		CSRFToken: extractCookieValue(acct.Cookie, "passport_csrf_token"),
		UserAgent: s.cfg.Upstream.UserAgent,
	}
	out := make([]doubao.UploadedImage, 0, len(imgs))
	for _, img := range imgs {
		cli := s.httpClientFor(acct)
		up, err := doubao.UploadImage(ctx, cli, cli, opt, img)
		if err != nil {
			return nil, err
		}
		out = append(out, up)
	}
	return out, nil
}
