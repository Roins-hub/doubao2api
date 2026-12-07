package doubao

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSafeImageDialContextBlocksPrivateAndPinsVerifiedIP(t *testing.T) {
	// 1. 禁止访问直连私网 / 回环 / CGNAT / 本地域名
	blockedTargets := []string{
		"127.0.0.1:80",
		"10.0.0.1:443",
		"192.168.1.10:80",
		"169.254.169.254:80",
		"100.64.0.1:80",
		"0.0.0.0:80",
		"[::1]:80",
		"255.255.255.255:80",
		"240.0.0.1:80",
		"localhost:80",
		"localhost.:80",
		"internal.local:443",
		"internal.local.:443",
	}
	dial := safeImageDialContext(nil, func(ctx context.Context, network, addr string) (net.Conn, error) {
		t.Fatalf("dial should not be called for blocked target %s", addr)
		return nil, nil
	})
	for _, target := range blockedTargets {
		if _, err := dial(context.Background(), "tcp", target); err == nil {
			t.Fatalf("expected target %q to be blocked", target)
		}
	}

	// 2. 混合解析（含任一内网 IP）必须整体拦截
	mixedDial := safeImageDialContext(
		func(ctx context.Context, host string) ([]net.IPAddr, error) {
			return []net.IPAddr{
				{IP: net.ParseIP("93.184.216.34")},
				{IP: net.ParseIP("127.0.0.1")},
			}, nil
		},
		func(ctx context.Context, network, addr string) (net.Conn, error) {
			t.Fatalf("dial should not be called for mixed resolution: %s", addr)
			return nil, nil
		},
	)
	if _, err := mixedDial(context.Background(), "tcp", "mixed.example.com:443"); err == nil {
		t.Fatal("expected mixed public+private resolution to be blocked")
	}

	// 3. 公网解析结果必须直接把已校验 IP 字面量传给底层 dial（防止二次 DNS 解析 rebinding）
	var dialedAddr string
	pinnedDial := safeImageDialContext(
		func(ctx context.Context, host string) ([]net.IPAddr, error) {
			if host != "cdn.example.com" {
				t.Fatalf("unexpected lookup host %q", host)
			}
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
		func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialedAddr = addr
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return c1, nil
		},
	)
	conn, err := pinnedDial(context.Background(), "tcp", "cdn.example.com:443")
	if err != nil {
		t.Fatalf("pinned dial failed: %v", err)
	}
	_ = conn.Close()
	if dialedAddr != "93.184.216.34:443" {
		t.Fatalf("dialed %q, want pinned IP 93.184.216.34:443", dialedAddr)
	}
}

func TestSafeImageClientBlocksRedirectToPrivateIP(t *testing.T) {
	// 搭建本地重定向服务：通过 mock 公网解析 + 自定义底层拨号连向测试服务器，模拟公网地址 302 跳转到内网/重绑定域名
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-loopback":
			http.Redirect(w, r, "http://127.0.0.1:9999/secret.png", http.StatusFound)
		case "/to-rebind":
			http.Redirect(w, r, "http://rebind.internal.test/secret.png", http.StatusFound)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer redirSrv.Close()
	srvAddr := strings.TrimPrefix(redirSrv.URL, "http://")

	baseDial := (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	c := newSafeImageClientWith(
		5*time.Second,
		func(ctx context.Context, host string) ([]net.IPAddr, error) {
			if host == "public.example.test" {
				return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
			}
			// 重定向后的目标解析为私网 IP
			return []net.IPAddr{{IP: net.ParseIP("10.0.0.5")}}, nil
		},
		func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr == "93.184.216.34:80" {
				return baseDial(ctx, network, srvAddr)
			}
			t.Fatalf("unexpected dial to %s", addr)
			return nil, nil
		},
	)

	if _, _, err := fetchRemoteImageWithClient(context.Background(), c, "http://public.example.test/to-loopback"); err == nil {
		t.Fatal("expected redirect to 127.0.0.1 to be blocked")
	}
	if _, _, err := fetchRemoteImageWithClient(context.Background(), c, "http://public.example.test/to-rebind"); err == nil {
		t.Fatal("expected redirect to private-resolved domain to be blocked")
	}
}
