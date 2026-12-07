package server

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"doubao2api/internal/config"
)

// parseProxyURL validates http / https / socks5 / socks5h proxy URLs. Empty string means direct connection.
// 错误消息不回显原始 URL，防止把含账号密码的代理串泄漏到日志或 HTTP 响应中。
func parseProxyURL(raw string) (*url.URL, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	u, err := url.Parse(s)
	if err != nil {
		return nil, fmt.Errorf("代理地址格式非法，请检查协议、特殊字符转义及主机端口")
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("不支持的代理协议 %q（仅支持 http / https / socks5 / socks5h）", u.Scheme)
	}
	host := u.Hostname()
	portStr := u.Port()
	if host == "" || portStr == "" {
		return nil, fmt.Errorf("代理地址缺少合法的主机或端口（如 socks5://user:pass@1.2.3.4:1080）")
	}
	port, perr := strconv.Atoi(portStr)
	if perr != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("代理端口非法（需在 1~65535 之间）")
	}
	return u, nil
}

type errRoundTripper struct{ err error }

func (e errRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

// dialSOCKS5 implements RFC 1928 / RFC 1929 SOCKS5 CONNECT (resolves domains remotely by default).
func dialSOCKS5(ctx context.Context, proxyURL *url.URL, network, addr string) (net.Conn, error) {
	if !strings.HasPrefix(network, "tcp") {
		return nil, fmt.Errorf("SOCKS5 仅支持 TCP，不支持 %s", network)
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("非法目标端口: %s", portStr)
	}

	var d net.Dialer
	d.Timeout = 15 * time.Second
	conn, err := d.DialContext(ctx, "tcp", proxyURL.Host)
	if err != nil {
		return nil, fmt.Errorf("连接 SOCKS5 代理失败: %w", err)
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	}
	fail := func(e error) (net.Conn, error) {
		_ = conn.Close()
		return nil, e
	}

	var user, pass string
	hasAuth := false
	if proxyURL.User != nil {
		user = proxyURL.User.Username()
		pass, _ = proxyURL.User.Password()
		hasAuth = true
	}

	// Greeting
	if hasAuth {
		if _, err := conn.Write([]byte{0x05, 0x02, 0x00, 0x02}); err != nil {
			return fail(err)
		}
	} else {
		if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
			return fail(err)
		}
	}
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		return fail(fmt.Errorf("SOCKS5 握手读取失败: %w", err))
	}
	if hdr[0] != 0x05 {
		return fail(fmt.Errorf("SOCKS5 版本异常: %d", hdr[0]))
	}
	switch hdr[1] {
	case 0x00:
		// No authentication
	case 0x02:
		if !hasAuth {
			return fail(fmt.Errorf("SOCKS5 代理需要账号密码认证"))
		}
		if len(user) > 255 || len(pass) > 255 {
			return fail(fmt.Errorf("SOCKS5 用户名或密码过长"))
		}
		authBuf := make([]byte, 0, 3+len(user)+len(pass))
		authBuf = append(authBuf, 0x01, byte(len(user)))
		authBuf = append(authBuf, []byte(user)...)
		authBuf = append(authBuf, byte(len(pass)))
		authBuf = append(authBuf, []byte(pass)...)
		if _, err := conn.Write(authBuf); err != nil {
			return fail(err)
		}
		authResp := make([]byte, 2)
		if _, err := io.ReadFull(conn, authResp); err != nil {
			return fail(fmt.Errorf("SOCKS5 认证响应读取失败: %w", err))
		}
		if authResp[1] != 0x00 {
			return fail(fmt.Errorf("SOCKS5 账号密码认证失败"))
		}
	default:
		return fail(fmt.Errorf("SOCKS5 代理拒绝认证方式: 0x%02x", hdr[1]))
	}

	// CONNECT request
	req := make([]byte, 0, 7+len(host))
	req = append(req, 0x05, 0x01, 0x00)
	if ip := net.ParseIP(host); ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			req = append(req, 0x01)
			req = append(req, ip4...)
		} else {
			req = append(req, 0x04)
			req = append(req, ip.To16()...)
		}
	} else {
		if len(host) > 255 {
			return fail(fmt.Errorf("目标域名过长"))
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, []byte(host)...)
	}
	var pbuf [2]byte
	binary.BigEndian.PutUint16(pbuf[:], uint16(port))
	req = append(req, pbuf[:]...)
	if _, err := conn.Write(req); err != nil {
		return fail(err)
	}

	// CONNECT reply
	rep := make([]byte, 4)
	if _, err := io.ReadFull(conn, rep); err != nil {
		return fail(fmt.Errorf("SOCKS5 连接响应失败: %w", err))
	}
	if rep[0] != 0x05 || rep[1] != 0x00 {
		return fail(fmt.Errorf("SOCKS5 CONNECT 失败，状态码 0x%02x", rep[1]))
	}
	var discardLen int
	switch rep[3] {
	case 0x01:
		discardLen = 4 + 2
	case 0x03:
		lbuf := make([]byte, 1)
		if _, err := io.ReadFull(conn, lbuf); err != nil {
			return fail(err)
		}
		discardLen = int(lbuf[0]) + 2
	case 0x04:
		discardLen = 16 + 2
	default:
		return fail(fmt.Errorf("SOCKS5 响应地址类型异常: 0x%02x", rep[3]))
	}
	if _, err := io.CopyN(io.Discard, conn, int64(discardLen)); err != nil {
		return fail(err)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// dialHTTPConnect is kept as a helper if needed; standard http.Transport handles HTTP/HTTPS proxies natively.
func dialHTTPConnect(ctx context.Context, proxyURL *url.URL, addr string) (net.Conn, error) {
	var d net.Dialer
	d.Timeout = 15 * time.Second
	conn, err := d.DialContext(ctx, "tcp", proxyURL.Host)
	if err != nil {
		return nil, err
	}
	req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n", addr, addr)
	if proxyURL.User != nil {
		u := proxyURL.User.Username()
		p, _ := proxyURL.User.Password()
		cred := base64.StdEncoding.EncodeToString([]byte(u + ":" + p))
		req += "Proxy-Authorization: Basic " + cred + "\r\n"
	}
	req += "\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		return nil, fmt.Errorf("HTTP 代理 CONNECT 返回 %s", resp.Status)
	}
	return conn, nil
}

func newTransportWithProxy(rawProxy string, respHeaderTimeout time.Duration) (*http.Transport, error) {
	pu, err := parseProxyURL(rawProxy)
	if err != nil {
		return nil, err
	}
	tr := newTransport()
	if respHeaderTimeout > 0 {
		tr.ResponseHeaderTimeout = respHeaderTimeout
	}
	if pu == nil {
		return tr, nil
	}
	switch strings.ToLower(pu.Scheme) {
	case "http", "https":
		tr.Proxy = http.ProxyURL(pu)
	case "socks5", "socks5h":
		tr.Proxy = nil
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dialSOCKS5(ctx, pu, network, addr)
		}
	}
	return tr, nil
}

func (s *Server) globalProxy() string {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	return s.cfg.Upstream.Proxy
}

func (s *Server) effectiveProxy(acct config.Account) string {
	if p := strings.TrimSpace(acct.Proxy); p != "" {
		return p
	}
	return strings.TrimSpace(s.globalProxy())
}

func (s *Server) clientForProxy(rawProxy string, streaming bool) *http.Client {
	p := strings.TrimSpace(rawProxy)
	if p == "" {
		if streaming {
			return s.stream
		}
		return s.http
	}
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	if streaming {
		if s.proxyStream == nil {
			s.proxyStream = map[string]*http.Client{}
		}
		if c, ok := s.proxyStream[p]; ok {
			return c
		}
		timeout := time.Duration(s.cfg.Upstream.TimeoutSeconds) * time.Second
		tr, err := newTransportWithProxy(p, timeout)
		if err != nil {
			logf("proxy_invalid proxy=%s err=%v", maskProxy(p), err)
			// 失败关闭（fail-closed）：已配置非空但非法的代理时绝不静默降级直连泄露服务器真实 IP
			return &http.Client{Transport: errRoundTripper{err: fmt.Errorf("上游代理配置无效: %w", err)}}
		}
		c := &http.Client{Transport: tr}
		s.proxyStream[p] = c
		return c
	}
	if s.proxyHTTP == nil {
		s.proxyHTTP = map[string]*http.Client{}
	}
	if c, ok := s.proxyHTTP[p]; ok {
		return c
	}
	timeout := time.Duration(s.cfg.Upstream.TimeoutSeconds) * time.Second
	tr, err := newTransportWithProxy(p, 0)
	if err != nil {
		logf("proxy_invalid proxy=%s err=%v", maskProxy(p), err)
		return &http.Client{Timeout: timeout, Transport: errRoundTripper{err: fmt.Errorf("上游代理配置无效: %w", err)}}
	}
	c := &http.Client{Timeout: timeout, Transport: tr}
	s.proxyHTTP[p] = c
	return c
}

func (s *Server) httpClientFor(acct config.Account) *http.Client {
	return s.clientForProxy(s.effectiveProxy(acct), false)
}

func (s *Server) streamClientFor(acct config.Account) *http.Client {
	return s.clientForProxy(s.effectiveProxy(acct), true)
}

func maskProxy(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		// 失败关闭脱敏：解析失败时绝不回显原始字符串（可能含未转义的账号密码）
		if schemeIdx := strings.Index(s, "://"); schemeIdx > 0 {
			rest := s[schemeIdx+3:]
			if at := strings.LastIndex(rest, "@"); at >= 0 {
				return s[:schemeIdx+3] + "***@" + rest[at+1:]
			}
		}
		return "<invalid-proxy>"
	}
	if u.User != nil {
		return u.Scheme + "://***@" + u.Host
	}
	return u.Scheme + "://" + u.Host
}

// GET /admin/proxy & POST /admin/proxy
func (s *Server) adminProxy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		p := s.globalProxy()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":     true,
			"proxy":  p,
			"masked": maskProxy(p),
		})
		return
	}
	var req struct {
		Proxy string `json:"proxy"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON", "bad_json", "invalid_request_error")
		return
	}
	p := strings.TrimSpace(req.Proxy)
	if _, err := parseProxyURL(p); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error(), "invalid_proxy", "invalid_request_error")
		return
	}
	s.proxyMu.Lock()
	oldHTTP := s.proxyHTTP
	oldStream := s.proxyStream
	s.cfg.Upstream.Proxy = p
	s.proxyHTTP = map[string]*http.Client{}
	s.proxyStream = map[string]*http.Client{}
	s.proxyMu.Unlock()
	for _, c := range oldHTTP {
		if c != nil {
			if tr, ok := c.Transport.(*http.Transport); ok {
				tr.CloseIdleConnections()
			}
		}
	}
	for _, c := range oldStream {
		if c != nil {
			if tr, ok := c.Transport.(*http.Transport); ok {
				tr.CloseIdleConnections()
			}
		}
	}
	logf("admin_proxy updated proxy=%s", maskProxy(p))
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"proxy":  p,
		"masked": maskProxy(p),
	})
}
