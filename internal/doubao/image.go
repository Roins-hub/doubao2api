package doubao

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	MaxImagesPerRequest = 10
	MaxImageBytes       = 15 << 20 // 15MB per image
)

// ImageRef represents an image extracted from OpenAI or Anthropic message content.
type ImageRef struct {
	URL       string // data:... URI or http(s)://... URL
	MediaType string // optional hint (e.g. from Anthropic base64 source)
	Base64    string // optional raw base64 (Anthropic)
}

// ImageInput holds validated binary image data ready to upload to Doubao ImageX.
type ImageInput struct {
	Data     []byte
	MimeType string // image/png, image/jpeg, image/gif, image/webp
	Filename string
	Width    int
	Height   int
}

// UploadedImage represents an image registered to a specific Doubao account.
type UploadedImage struct {
	URI        string
	Identifier string
	Filename   string
	MimeType   string
	Width      int
	Height     int
}

// Attachment builds the Doubao block_type=10052 attachment_block entry.
func (u UploadedImage) Attachment() map[string]any {
	format := "png"
	if _, sub, ok := strings.Cut(u.MimeType, "/"); ok && sub != "" {
		format = sub
	}
	return map[string]any{
		"type":       1,
		"identifier": u.Identifier,
		"image": map[string]any{
			"name": u.Filename,
			"uri":  u.URI,
			"image_ori": map[string]any{
				"url":         "",
				"width":       u.Width,
				"height":      u.Height,
				"format":      format,
				"url_formats": map[string]any{},
			},
		},
		"parse_state":   1,
		"review_state":  1,
		"upload_status": 1,
		"progress":      100,
		"src":           "",
	}
}

// ImageRefs extracts image references from a single Msg's JSON content.
func (m Msg) ImageRefs() []ImageRef {
	if len(m.Content) == 0 {
		return nil
	}
	var rawParts []json.RawMessage
	if json.Unmarshal(m.Content, &rawParts) != nil {
		return nil
	}
	var out []ImageRef
	for _, rp := range rawParts {
		var obj map[string]json.RawMessage
		if json.Unmarshal(rp, &obj) != nil {
			continue
		}
		var typ string
		_ = json.Unmarshal(obj["type"], &typ)
		switch strings.ToLower(strings.TrimSpace(typ)) {
		case "image_url", "input_image":
			rawIU, ok := obj["image_url"]
			if !ok {
				continue
			}
			var s string
			if json.Unmarshal(rawIU, &s) == nil && strings.TrimSpace(s) != "" {
				out = append(out, ImageRef{URL: strings.TrimSpace(s)})
				continue
			}
			var nested struct {
				URL string `json:"url"`
			}
			if json.Unmarshal(rawIU, &nested) == nil && strings.TrimSpace(nested.URL) != "" {
				out = append(out, ImageRef{URL: strings.TrimSpace(nested.URL)})
			}
		case "image":
			var src struct {
				Type      string `json:"type"`
				MediaType string `json:"media_type"`
				Data      string `json:"data"`
				URL       string `json:"url"`
			}
			if rawSrc, ok := obj["source"]; ok && json.Unmarshal(rawSrc, &src) == nil {
				switch strings.ToLower(strings.TrimSpace(src.Type)) {
				case "base64":
					if strings.TrimSpace(src.Data) != "" {
						out = append(out, ImageRef{MediaType: strings.TrimSpace(src.MediaType), Base64: strings.TrimSpace(src.Data)})
					}
				case "url":
					if strings.TrimSpace(src.URL) != "" {
						out = append(out, ImageRef{URL: strings.TrimSpace(src.URL)})
					}
				}
			}
		}
	}
	return out
}

// HasImages returns true if this message contains at least one image content part.
func (m Msg) HasImages() bool {
	return len(m.ImageRefs()) > 0
}

// ExtractImageRefs collects image references across messages (or only the trailing user/tool turn when reusing a conversation).
func ExtractImageRefs(msgs []Msg, onlyLastTurn bool) []ImageRef {
	if onlyLastTurn {
		lastTurnStart := len(msgs)
		for i := len(msgs) - 1; i >= 0; i-- {
			r := strings.ToLower(strings.TrimSpace(msgs[i].Role))
			if r == "user" || r == "tool" {
				lastTurnStart = i
			} else {
				break
			}
		}
		if lastTurnStart >= len(msgs) {
			return nil
		}
		var out []ImageRef
		for i := lastTurnStart; i < len(msgs); i++ {
			out = append(out, msgs[i].ImageRefs()...)
		}
		return out
	}
	var all []ImageRef
	for _, m := range msgs {
		r := strings.ToLower(strings.TrimSpace(m.Role))
		if r == "user" || r == "tool" {
			all = append(all, m.ImageRefs()...)
		}
	}
	return all
}

// PrepareImageInputs decodes data URIs / base64 and downloads remote http(s) image URLs (with SSRF guard).
func PrepareImageInputs(ctx context.Context, client *http.Client, refs []ImageRef) ([]ImageInput, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if len(refs) > MaxImagesPerRequest {
		return nil, fmt.Errorf("单次请求图片数量超过上限（最多 %d 张）", MaxImagesPerRequest)
	}
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	out := make([]ImageInput, 0, len(refs))
	for idx, ref := range refs {
		var (
			data     []byte
			mimeHint string
			err      error
		)
		if ref.Base64 != "" {
			mimeHint = ref.MediaType
			data, err = decodeBase64Payload(ref.Base64)
		} else if strings.HasPrefix(strings.ToLower(ref.URL), "data:") {
			mimeHint, data, err = decodeDataURI(ref.URL)
		} else if strings.HasPrefix(strings.ToLower(ref.URL), "http://") || strings.HasPrefix(strings.ToLower(ref.URL), "https://") {
			mimeHint, data, err = fetchRemoteImage(ctx, client, ref.URL)
		} else {
			return nil, fmt.Errorf("第 %d 张图片格式不支持（仅支持 data:image/...;base64 或 http/https 图片链接）", idx+1)
		}
		if err != nil {
			return nil, fmt.Errorf("第 %d 张图片解析失败: %w", idx+1, err)
		}
		if len(data) == 0 {
			return nil, fmt.Errorf("第 %d 张图片内容为空", idx+1)
		}
		if len(data) > MaxImageBytes {
			return nil, fmt.Errorf("第 %d 张图片超过 15MB 大小限制", idx+1)
		}
		mimeType, ext, err := detectImageMime(data, mimeHint)
		if err != nil {
			return nil, fmt.Errorf("第 %d 张图片类型不受支持: %w", idx+1, err)
		}
		w, h := sniffImageDimensions(data, mimeType)
		out = append(out, ImageInput{
			Data:     data,
			MimeType: mimeType,
			Filename: fmt.Sprintf("image_%d.%s", idx+1, ext),
			Width:    w,
			Height:   h,
		})
	}
	return out, nil
}

func decodeBase64Payload(raw string) ([]byte, error) {
	cleaned := strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, raw)
	if len(cleaned) > (MaxImageBytes*4)/3+1024 {
		return nil, fmt.Errorf("base64 图片体积超过 15MB 上限")
	}
	b, err := base64.StdEncoding.DecodeString(cleaned)
	if err != nil {
		b, err = base64.RawStdEncoding.DecodeString(cleaned)
	}
	if err != nil {
		return nil, fmt.Errorf("无效的 base64 编码")
	}
	return b, nil
}

func decodeDataURI(uri string) (string, []byte, error) {
	comma := strings.IndexByte(uri, ',')
	if comma < 0 {
		return "", nil, fmt.Errorf("无效的 data URI")
	}
	meta := uri[len("data:"):comma]
	payload := uri[comma+1:]
	if !strings.Contains(strings.ToLower(meta), ";base64") {
		return "", nil, fmt.Errorf("data URI 必须为 base64 编码")
	}
	mimeHint := strings.TrimSpace(strings.Split(meta, ";")[0])
	b, err := decodeBase64Payload(payload)
	return mimeHint, b, err
}

func isPrivateIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if !ip.IsGlobalUnicast() || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	if ip4 := ip.To4(); ip4 != nil {
		if ip4[0] == 0 {
			return true
		}
		if ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
			return true
		}
		if ip4[0] >= 240 {
			return true
		}
		return false
	}
	// 拦截 IPv6 过渡/映射前缀（NAT64 64:ff9b::/96、64:ff9b:1::/48、6to4 2002::/16、IPv4-compatible ::/96）
	if ip16 := ip.To16(); ip16 != nil {
		// 64:ff9b::/96 & 64:ff9b:1::/48
		if ip16[0] == 0x00 && ip16[1] == 0x64 && ip16[2] == 0xff && ip16[3] == 0x9b {
			return true
		}
		// 2002::/16 (6to4)
		if ip16[0] == 0x20 && ip16[1] == 0x02 {
			return true
		}
		// ::/96 (IPv4-compatible IPv6)
		allZero := true
		for i := 0; i < 12; i++ {
			if ip16[i] != 0 {
				allZero = false
				break
			}
		}
		if allZero {
			return true
		}
	}
	return false
}

func isDisallowedHostName(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	return h == "" || h == "localhost" || strings.HasSuffix(h, ".local")
}

func validateRemoteImageURLSyntax(u *url.URL) error {
	if u == nil {
		return fmt.Errorf("图片 URL 格式非法")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("图片 URL 仅支持 http/https")
	}
	host := u.Hostname()
	if isDisallowedHostName(host) {
		return fmt.Errorf("禁止访问本机或内网图片地址")
	}
	if ip := net.ParseIP(host); ip != nil && isPrivateIP(ip) {
		return fmt.Errorf("禁止访问内网 IP 图片地址")
	}
	return nil
}

type ipLookupFunc func(ctx context.Context, host string) ([]net.IPAddr, error)
type rawDialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// safeImageDialContext 在实际建连时解析目标域名、校验全部解析 IP 均为公网地址，
// 并直接向已校验通过的 IP 字面量发起拨号，防止 DNS rebinding / 预检与拨号分离绕过。
func safeImageDialContext(lookup ipLookupFunc, dial rawDialFunc) rawDialFunc {
	if lookup == nil {
		lookup = net.DefaultResolver.LookupIPAddr
	}
	if dial == nil {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		dial = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("图片目标地址非法")
		}
		if isDisallowedHostName(host) {
			return nil, fmt.Errorf("禁止访问本机或内网图片地址")
		}
		if ip := net.ParseIP(host); ip != nil {
			if isPrivateIP(ip) {
				return nil, fmt.Errorf("禁止访问内网 IP 图片地址")
			}
			return dial(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		addrs, err := lookup(ctx, host)
		if err != nil || len(addrs) == 0 {
			return nil, fmt.Errorf("图片域名解析失败")
		}
		for _, a := range addrs {
			if isPrivateIP(a.IP) {
				return nil, fmt.Errorf("图片域名解析到内网地址，已拦截")
			}
		}
		var lastErr error
		for _, a := range addrs {
			conn, derr := dial(ctx, network, net.JoinHostPort(a.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		return nil, lastErr
	}
}

// NewSafeImageClient 构造专用于下载用户提供远程图片的 HTTP 客户端：
// 禁用环境代理、在 DialContext 阶段绑定已校验公网 IP 拨号，并让所有重定向遵守同一策略。
func NewSafeImageClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	return newSafeImageClientWith(timeout, nil, nil)
}

func newSafeImageClientWith(timeout time.Duration, lookup ipLookupFunc, dial rawDialFunc) *http.Client {
	tr := &http.Transport{
		Proxy:                 nil,
		DialContext:           safeImageDialContext(lookup, dial),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: timeout,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("图片链接重定向次数过多")
			}
			return validateRemoteImageURLSyntax(req.URL)
		},
	}
}

func fetchRemoteImage(ctx context.Context, client *http.Client, rawURL string) (string, []byte, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", nil, fmt.Errorf("图片 URL 格式非法")
	}
	if err := validateRemoteImageURLSyntax(u); err != nil {
		return "", nil, err
	}
	timeout := 20 * time.Second
	if client != nil && client.Timeout > 0 {
		timeout = client.Timeout
	}
	c := NewSafeImageClient(timeout)
	if tr, ok := c.Transport.(*http.Transport); ok {
		defer tr.CloseIdleConnections()
	}
	return fetchRemoteImageWithClient(ctx, c, u.String())
}

func fetchRemoteImageWithClient(ctx context.Context, c *http.Client, rawURL string) (string, []byte, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", nil, fmt.Errorf("图片 URL 格式非法")
	}
	if err := validateRemoteImageURLSyntax(u); err != nil {
		return "", nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/147.0.0.0 Safari/537.36")
	resp, err := c.Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("下载远程图片失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", nil, fmt.Errorf("远程图片返回 HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxImageBytes+1))
	if err != nil {
		return "", nil, err
	}
	if len(data) > MaxImageBytes {
		return "", nil, fmt.Errorf("远程图片超过 15MB 限制")
	}
	ct := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
	return ct, data, nil
}

func detectImageMime(data []byte, hint string) (mimeType, ext string, err error) {
	switch {
	case len(data) >= 8 && bytes.Equal(data[:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}):
		return "image/png", "png", nil
	case len(data) >= 3 && data[0] == 0xff && data[1] == 0xd8 && data[2] == 0xff:
		return "image/jpeg", "jpg", nil
	case len(data) >= 6 && (string(data[:6]) == "GIF87a" || string(data[:6]) == "GIF89a"):
		return "image/gif", "gif", nil
	case len(data) >= 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP":
		return "image/webp", "webp", nil
	}
	det := strings.ToLower(strings.TrimSpace(http.DetectContentType(data)))
	if det == "application/octet-stream" && hint != "" {
		det = strings.ToLower(strings.TrimSpace(hint))
	}
	switch det {
	case "image/png":
		return "image/png", "png", nil
	case "image/jpeg", "image/jpg":
		return "image/jpeg", "jpg", nil
	case "image/gif":
		return "image/gif", "gif", nil
	case "image/webp":
		return "image/webp", "webp", nil
	default:
		return "", "", fmt.Errorf("仅支持 PNG / JPEG / GIF / WebP（检测到 %s）", det)
	}
}

func sniffImageDimensions(data []byte, mimeType string) (int, int) {
	if mimeType == "image/webp" {
		return parseWebPDimensions(data)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return 0, 0
	}
	return cfg.Width, cfg.Height
}

func parseWebPDimensions(b []byte) (int, int) {
	if len(b) < 30 || string(b[:4]) != "RIFF" || string(b[8:12]) != "WEBP" {
		return 0, 0
	}
	chunk := string(b[12:16])
	switch chunk {
	case "VP8X":
		if len(b) >= 30 {
			w := 1 + (int(b[24]) | (int(b[25]) << 8) | (int(b[26]) << 16))
			h := 1 + (int(b[27]) | (int(b[28]) << 8) | (int(b[29]) << 16))
			return w, h
		}
	case "VP8 ":
		if len(b) >= 30 && b[23] == 0x9d && b[24] == 0x01 && b[25] == 0x2a {
			w := int(binary.LittleEndian.Uint16(b[26:28])) & 0x3fff
			h := int(binary.LittleEndian.Uint16(b[28:30])) & 0x3fff
			return w, h
		}
	case "VP8L":
		if len(b) >= 25 && b[20] == 0x2f {
			bits := binary.LittleEndian.Uint32(b[21:25])
			w := int(bits&0x3fff) + 1
			h := int((bits>>14)&0x3fff) + 1
			return w, h
		}
	}
	return 0, 0
}

// ---------- 4-Step Doubao ImageX Upload Protocol ----------

// UploadOptions carries account & upstream details for Doubao image upload.
type UploadOptions struct {
	BaseURL   string // e.g. "https://www.doubao.com" (or httptest URL in unit tests)
	RawQuery  string // query string matching /chat/completion
	Cookie    string
	CSRFToken string
	UserAgent string
}

type imagexCredentials struct {
	AccessKey    string `json:"access_key"`
	SecretKey    string `json:"secret_key"`
	SessionToken string `json:"session_token"`
}

func allowedUploadBase(host string, imagex bool, baseURL string) (string, error) {
	h := strings.TrimSpace(host)
	if h == "" || strings.ContainsAny(h, "/@?#\\ \t\r\n") {
		return "", fmt.Errorf("上游返回非法上传域名: %q", host)
	}
	if bu, err := url.Parse(baseURL); err == nil && bu.Scheme == "http" {
		if buHost := bu.Hostname(); buHost == "127.0.0.1" || buHost == "localhost" {
			if strings.EqualFold(h, bu.Host) {
				return "http://" + h, nil
			}
		}
	}
	if strings.Contains(h, ":") {
		return "", fmt.Errorf("上游返回带端口的非法上传域名: %q", host)
	}
	parsed, err := url.Parse("https://" + h)
	if err != nil || parsed.User != nil || parsed.Port() != "" || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || !strings.EqualFold(parsed.Hostname(), h) {
		return "", fmt.Errorf("上游返回非法上传域名: %q", host)
	}
	lower := strings.ToLower(parsed.Hostname())
	if imagex {
		if lower != "imagex.bytedanceapi.com" && lower != "imagex.volcengineapi.com" {
			return "", fmt.Errorf("不受支持的 ImageX 域名: %q", host)
		}
		return "https://" + lower, nil
	}
	for _, sfx := range []string{".snssdk.com", ".byteimg.com", ".volces.com"} {
		if len(lower) > len(sfx) && strings.HasSuffix(lower, sfx) {
			return "https://" + lower, nil
		}
	}
	return "", fmt.Errorf("不受支持的图片存储域名: %q", host)
}

func awsEscape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func imagexQuery(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, awsEscape(k)+"="+awsEscape(params[k]))
	}
	return strings.Join(parts, "&")
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// SignImageXRequest computes AWS4-HMAC-SHA256 headers for ByteDance ImageX STS upload.
func SignImageXRequest(method string, params map[string]string, creds imagexCredentials, body []byte, now time.Time) map[string]string {
	ts := now.UTC().Format("20060102T150405Z")
	day := ts[:8]
	scope := day + "/cn-north-1/imagex/aws4_request"
	bodyHash := sha256Hex(body)

	hdrs := map[string]string{
		"x-amz-date":           ts,
		"x-amz-security-token": creds.SessionToken,
	}
	if len(body) > 0 {
		hdrs["x-amz-content-sha256"] = bodyHash
	}
	names := make([]string, 0, len(hdrs))
	for k := range hdrs {
		names = append(names, k)
	}
	sort.Strings(names)
	var canonHdrs strings.Builder
	for _, k := range names {
		canonHdrs.WriteString(k)
		canonHdrs.WriteByte(':')
		canonHdrs.WriteString(hdrs[k])
		canonHdrs.WriteByte('\n')
	}
	signedHdrs := strings.Join(names, ";")
	canonical := strings.Join([]string{
		strings.ToUpper(method),
		"/",
		imagexQuery(params),
		canonHdrs.String(),
		signedHdrs,
		bodyHash,
	}, "\n")
	toSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		ts,
		scope,
		sha256Hex([]byte(canonical)),
	}, "\n")
	kDate := hmacSHA256([]byte("AWS4"+creds.SecretKey), []byte(day))
	kRegion := hmacSHA256(kDate, []byte("cn-north-1"))
	kService := hmacSHA256(kRegion, []byte("imagex"))
	kSigning := hmacSHA256(kService, []byte("aws4_request"))
	sig := hex.EncodeToString(hmacSHA256(kSigning, []byte(toSign)))

	hdrs["Authorization"] = fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		creds.AccessKey, scope, signedHdrs, sig,
	)
	return hdrs
}

func escapeURIPath(uri string) string {
	segs := strings.Split(uri, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}

func noRedirectClient(c *http.Client) *http.Client {
	if c == nil {
		c = &http.Client{Timeout: 30 * time.Second}
	}
	cp := *c
	cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return fmt.Errorf("禁止图片上传接口重定向到 %s", req.URL.Hostname())
	}
	return &cp
}

// UploadImage executes Doubao's 4-step image upload & account registration protocol.
func UploadImage(ctx context.Context, apiClient, storageClient *http.Client, opt UploadOptions, img ImageInput) (UploadedImage, error) {
	apiClient = noRedirectClient(apiClient)
	storageClient = noRedirectClient(storageClient)
	base := strings.TrimRight(opt.BaseURL, "/")

	apiPost := func(path string, payload any) (map[string]any, error) {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		target := base + path
		if opt.RawQuery != "" {
			target += "?" + opt.RawQuery
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Origin", base)
		req.Header.Set("Referer", base+"/chat/")
		req.Header.Set("agw-js-conv", "str")
		if opt.UserAgent != "" {
			req.Header.Set("User-Agent", opt.UserAgent)
		}
		if opt.Cookie != "" {
			req.Header.Set("Cookie", opt.Cookie)
		}
		if opt.CSRFToken != "" {
			req.Header.Set("X-Tt-Passport-Csrf-Token", opt.CSRFToken)
		}
		resp, err := apiClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("豆包图片接口连接失败: %w", err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("豆包图片接口返回 HTTP %d: %s", resp.StatusCode, string(body))
		}
		var env struct {
			Code int            `json:"code"`
			Msg  string         `json:"msg"`
			Data map[string]any `json:"data"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			return nil, fmt.Errorf("豆包图片接口返回非 JSON")
		}
		if env.Code != 0 {
			return nil, fmt.Errorf("豆包图片接口报错(%d): %s", env.Code, env.Msg)
		}
		if env.Data == nil {
			return nil, fmt.Errorf("豆包图片接口未返回 data")
		}
		return env.Data, nil
	}

	// Step 1: /alice/resource/prepare_upload
	prepData, err := apiPost("/alice/resource/prepare_upload", map[string]any{
		"tenant_id":     "5",
		"scene_id":      "5",
		"resource_type": 2,
	})
	if err != nil {
		return UploadedImage{}, fmt.Errorf("prepare_upload 失败: %w", err)
	}
	uploadHost, _ := prepData["upload_host"].(string)
	serviceID, _ := prepData["service_id"].(string)
	imagexBase, err := allowedUploadBase(uploadHost, true, base)
	if err != nil {
		return UploadedImage{}, err
	}
	authRaw, _ := json.Marshal(prepData["upload_auth_token"])
	var creds imagexCredentials
	_ = json.Unmarshal(authRaw, &creds)
	if serviceID == "" || creds.AccessKey == "" || creds.SecretKey == "" || creds.SessionToken == "" {
		return UploadedImage{}, fmt.Errorf("prepare_upload 返回凭证不完整")
	}

	// Step 2: ImageX ApplyImageUpload (AWS4 signed, NO cookies)
	ext := ".png"
	if dot := strings.LastIndexByte(img.Filename, '.'); dot >= 0 {
		ext = img.Filename[dot:]
	}
	applyParams := map[string]string{
		"Action":          "ApplyImageUpload",
		"Version":         "2018-08-01",
		"ServiceId":       serviceID,
		"FileSize":        strconv.Itoa(len(img.Data)),
		"FileExtension":   ext,
		"s":               imgRandHex(6),
		"device_platform": "web",
	}
	applyReq, err := http.NewRequestWithContext(ctx, http.MethodGet, imagexBase+"/?"+imagexQuery(applyParams), nil)
	if err != nil {
		return UploadedImage{}, err
	}
	for k, v := range SignImageXRequest(http.MethodGet, applyParams, creds, nil, time.Now()) {
		applyReq.Header.Set(k, v)
	}
	applyResp, err := storageClient.Do(applyReq)
	if err != nil {
		return UploadedImage{}, fmt.Errorf("ApplyImageUpload 请求失败: %w", err)
	}
	applyBody, _ := io.ReadAll(io.LimitReader(applyResp.Body, 2<<20))
	applyResp.Body.Close()
	if applyResp.StatusCode != http.StatusOK {
		return UploadedImage{}, fmt.Errorf("ApplyImageUpload 返回 HTTP %d", applyResp.StatusCode)
	}
	var applied struct {
		ResponseMetadata struct {
			Error any `json:"Error"`
		} `json:"ResponseMetadata"`
		Result struct {
			UploadAddress struct {
				SessionKey  string   `json:"SessionKey"`
				UploadHosts []string `json:"UploadHosts"`
				StoreInfos  []struct {
					StoreUri string `json:"StoreUri"`
					Auth     string `json:"Auth"`
				} `json:"StoreInfos"`
			} `json:"UploadAddress"`
		} `json:"Result"`
	}
	if err := json.Unmarshal(applyBody, &applied); err != nil || applied.ResponseMetadata.Error != nil {
		return UploadedImage{}, fmt.Errorf("ApplyImageUpload 被上游拒绝")
	}
	addr := applied.Result.UploadAddress
	if len(addr.UploadHosts) == 0 || len(addr.StoreInfos) == 0 || addr.SessionKey == "" {
		return UploadedImage{}, fmt.Errorf("ApplyImageUpload 未返回上传地址")
	}
	storeURI := addr.StoreInfos[0].StoreUri
	storeAuth := addr.StoreInfos[0].Auth
	if storeURI == "" || storeAuth == "" || strings.HasPrefix(storeURI, "/") || strings.Contains(storeURI, "..") {
		return UploadedImage{}, fmt.Errorf("ApplyImageUpload 返回非法 StoreUri")
	}
	uploadBase, err := allowedUploadBase(addr.UploadHosts[0], false, base)
	if err != nil {
		return UploadedImage{}, err
	}

	// Step 3a: Binary transfer to storage host
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadBase+"/upload/v1/"+escapeURIPath(storeURI), bytes.NewReader(img.Data))
	if err != nil {
		return UploadedImage{}, err
	}
	putReq.Header.Set("Authorization", storeAuth)
	putReq.Header.Set("Content-CRC32", fmt.Sprintf("%08x", crc32.ChecksumIEEE(img.Data)))
	putReq.Header.Set("Content-Type", "application/octet-stream")
	putResp, err := storageClient.Do(putReq)
	if err != nil {
		return UploadedImage{}, fmt.Errorf("图片分片上传失败: %w", err)
	}
	putBody, _ := io.ReadAll(io.LimitReader(putResp.Body, 1<<20))
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		return UploadedImage{}, fmt.Errorf("图片存储上传返回 HTTP %d", putResp.StatusCode)
	}
	var putRes struct {
		Code any `json:"code"`
	}
	if err := json.Unmarshal(putBody, &putRes); err != nil {
		return UploadedImage{}, fmt.Errorf("图片存储上传返回非 JSON")
	}
	if putRes.Code != nil {
		cs := fmt.Sprint(putRes.Code)
		if cs != "0" && cs != "2000" {
			return UploadedImage{}, fmt.Errorf("图片存储上传被拒绝(code=%s)", cs)
		}
	}

	// Step 3b: ImageX CommitImageUpload (AWS4 signed)
	commitParams := map[string]string{
		"Action":    "CommitImageUpload",
		"Version":   "2018-08-01",
		"ServiceId": serviceID,
	}
	commitBody, _ := json.Marshal(map[string]string{"SessionKey": addr.SessionKey})
	commitReq, err := http.NewRequestWithContext(ctx, http.MethodPost, imagexBase+"/?"+imagexQuery(commitParams), bytes.NewReader(commitBody))
	if err != nil {
		return UploadedImage{}, err
	}
	for k, v := range SignImageXRequest(http.MethodPost, commitParams, creds, commitBody, time.Now()) {
		commitReq.Header.Set(k, v)
	}
	commitReq.Header.Set("Content-Type", "application/json")
	commitResp, err := storageClient.Do(commitReq)
	if err != nil {
		return UploadedImage{}, fmt.Errorf("CommitImageUpload 失败: %w", err)
	}
	commitRespBody, _ := io.ReadAll(io.LimitReader(commitResp.Body, 2<<20))
	commitResp.Body.Close()
	if commitResp.StatusCode != http.StatusOK {
		return UploadedImage{}, fmt.Errorf("CommitImageUpload 返回 HTTP %d", commitResp.StatusCode)
	}
	var committed struct {
		ResponseMetadata struct {
			Error any `json:"Error"`
		} `json:"ResponseMetadata"`
		Result struct {
			Results []struct {
				UriStatus int `json:"UriStatus"`
			} `json:"Results"`
		} `json:"Result"`
	}
	if err := json.Unmarshal(commitRespBody, &committed); err != nil || committed.ResponseMetadata.Error != nil {
		return UploadedImage{}, fmt.Errorf("CommitImageUpload 被拒绝")
	}
	if len(committed.Result.Results) == 0 || committed.Result.Results[0].UriStatus != 2000 {
		return UploadedImage{}, fmt.Errorf("CommitImageUpload 未确认图片状态")
	}

	// Step 4: /alice/resource/register (binds URI to this account)
	identifier := imgRandHex(16)
	md5Sum := md5.Sum(img.Data)
	format := "png"
	if _, sub, ok := strings.Cut(img.MimeType, "/"); ok && sub != "" {
		format = sub
	}
	regData, err := apiPost("/alice/resource/register", map[string]any{
		"tenant_id": "5",
		"scene_id":  "5",
		"resource_list": []any{
			map[string]any{
				"uri":           storeURI,
				"resource_type": 2,
				"meta": map[string]any{
					"image_meta": map[string]any{
						"data":        map[string]any{"md5": hex.EncodeToString(md5Sum[:]), "identifier": identifier},
						"parse_extra": map[string]any{},
						"image_info": map[string]any{
							"file_name": img.Filename,
							"format":    format,
							"size":      len(img.Data),
						},
					},
				},
			},
		},
	})
	if err != nil {
		return UploadedImage{}, fmt.Errorf("register 失败: %w", err)
	}
	rec, _ := regData[storeURI].(map[string]any)
	if rec == nil || rec["resource_id"] == nil || fmt.Sprint(rec["resource_id"]) == "" {
		return UploadedImage{}, fmt.Errorf("register 未返回 resource_id")
	}
	return UploadedImage{
		URI:        storeURI,
		Identifier: identifier,
		Filename:   img.Filename,
		MimeType:   img.MimeType,
		Width:      img.Width,
		Height:     img.Height,
	}, nil
}

func imgRandHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
