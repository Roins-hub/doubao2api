package server

import (
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func startTestSOCKS5(t *testing.T, wantUser, wantPass string) (string, *int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var hits int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				hdr := make([]byte, 2)
				if _, err := io.ReadFull(c, hdr); err != nil || hdr[0] != 5 {
					return
				}
				methods := make([]byte, hdr[1])
				if _, err := io.ReadFull(c, methods); err != nil {
					return
				}
				if wantUser != "" {
					_, _ = c.Write([]byte{5, 2})
					ah := make([]byte, 2)
					if _, err := io.ReadFull(c, ah); err != nil {
						return
					}
					ub := make([]byte, ah[1])
					_, _ = io.ReadFull(c, ub)
					pl := make([]byte, 1)
					_, _ = io.ReadFull(c, pl)
					pb := make([]byte, pl[0])
					_, _ = io.ReadFull(c, pb)
					if string(ub) != wantUser || string(pb) != wantPass {
						_, _ = c.Write([]byte{1, 1})
						return
					}
					_, _ = c.Write([]byte{1, 0})
				} else {
					_, _ = c.Write([]byte{5, 0})
				}
				req := make([]byte, 4)
				if _, err := io.ReadFull(c, req); err != nil || req[1] != 1 {
					return
				}
				var host string
				switch req[3] {
				case 1:
					ip := make([]byte, 4)
					_, _ = io.ReadFull(c, ip)
					host = net.IP(ip).String()
				case 3:
					lb := make([]byte, 1)
					_, _ = io.ReadFull(c, lb)
					dom := make([]byte, lb[0])
					_, _ = io.ReadFull(c, dom)
					host = string(dom)
				default:
					return
				}
				pb := make([]byte, 2)
				_, _ = io.ReadFull(c, pb)
				port := binary.BigEndian.Uint16(pb)
				target, err := net.Dial("tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
				if err != nil {
					return
				}
				defer target.Close()
				atomic.AddInt32(&hits, 1)
				_, _ = c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0})
				go func() { _, _ = io.Copy(target, c) }()
				_, _ = io.Copy(c, target)
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String(), &hits
}

func TestGlobalAndPerAccountSOCKS5Proxy(t *testing.T) {
	f := newFakeDoubao(t)
	globalAddr, globalHits := startTestSOCKS5(t, "u1", "p1")
	acctAddr, acctHits := startTestSOCKS5(t, "u2", "p2")

	s, _ := newAuditTestServer(t, f.srv.URL, func(cfg map[string]any) {
		up := cfg["upstream"].(map[string]any)
		up["proxy"] = "socks5://u1:p1@" + globalAddr
		cfg["accounts"] = []map[string]any{
			{"name": "a1", "cookie": "sessionid=test1", "proxy": "socks5://u2:p2@" + acctAddr},
		}
	})

	// 1. Account a1 has its own per-account SOCKS5 proxy -> must hit acctHits, NOT globalHits
	rec := post(t, s, `{"model":"deepseek","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("per-account socks5 failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(acctHits) == 0 {
		t.Fatalf("expected per-account SOCKS5 proxy to be used")
	}
	if atomic.LoadInt32(globalHits) != 0 {
		t.Fatalf("expected global proxy NOT to be used when account has its own proxy")
	}

	// 2. Remove account proxy -> must fall back to global SOCKS5 proxy
	s.mu.Lock()
	a := s.accs["a1"]
	a.Proxy = ""
	s.accs["a1"] = a
	s.mu.Unlock()
	rec2 := post(t, s, `{"model":"deepseek","messages":[{"role":"user","content":"hi2"}]}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("global socks5 failed: code=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if atomic.LoadInt32(globalHits) == 0 {
		t.Fatalf("expected global SOCKS5 proxy to be used")
	}

	// 3. Hot-update global proxy via POST /admin/proxy
	areq := httptest.NewRequest(http.MethodPost, "/admin/proxy", strings.NewReader(`{"proxy":""}`))
	areq.RemoteAddr = "127.0.0.1:12345"
	areq.Header.Set("Authorization", "Bearer sk-down")
	arec := httptest.NewRecorder()
	s.ServeHTTP(arec, areq)
	if arec.Code != http.StatusOK || !strings.Contains(arec.Body.String(), `"ok":true`) {
		t.Fatalf("admin/proxy clear failed: code=%d body=%s", arec.Code, arec.Body.String())
	}
}
