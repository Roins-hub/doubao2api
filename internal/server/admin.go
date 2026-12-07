package server

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"doubao2api/internal/config"
	"doubao2api/internal/pool"
)

// accountsFile 账号文件（面板写入后调用 /admin/reload 热加载）。
type accountsFile struct {
	Accounts []config.Account `json:"accounts"`
}

func (s *Server) accountsPath() string {
	if p := os.Getenv("DOUBAO2API_ACCOUNTS"); p != "" {
		return p
	}
	exe, err := os.Executable()
	if err != nil {
		return "accounts.json"
	}
	return filepath.Join(filepath.Dir(exe), "accounts.json")
}

// adminListAccounts 返回账号名与可用状态（不下发 Cookie）。
func (s *Server) adminListAccounts(w http.ResponseWriter, r *http.Request) {
	stats := s.pool.Stats()
	out := make([]map[string]any, 0, len(stats))
	s.mu.Lock()
	for _, st := range stats {
		item := map[string]any{
			"name":         st.Name,
			"cooling":      st.Cooling,
			"cool_left_ms": st.CoolLeftMS,
			"disabled":     st.Disabled,
			"fails":        st.Fails,
			"in_flight":    st.InFlight,
			"priority":     st.Priority,
			"reason":       st.Reason,
		}
		if a, ok := s.accs[st.Name]; ok {
			item["device_id"] = a.DeviceID
			item["note"] = a.Note
			item["proxy"] = maskProxy(a.Proxy)
		}
		out = append(out, item)
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"accounts": out, "healthy": s.pool.Healthy(), "total": s.pool.Len()})
}

// adminReload 从 accounts.json 热同步账号：
// 新增、更新（Cookie 变更自动复活）、移出面板已停用的文件来源账号。
func (s *Server) adminReload(w http.ResponseWriter, r *http.Request) {
	path := s.accountsPath()
	raw, err := os.ReadFile(path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "读取账号文件失败: "+err.Error(), "accounts_file_error", "invalid_request_error")
		return
	}
	var f accountsFile
	if err := json.Unmarshal(raw, &f); err != nil {
		writeErr(w, http.StatusBadRequest, "账号文件格式错误: "+err.Error(), "accounts_parse_error", "invalid_request_error")
		return
	}

	added := []string{}
	updated := []string{}
	removed := []string{}
	toEnable := []string{}
	seen := map[string]bool{}

	s.mu.Lock()
	for i := range f.Accounts {
		a := f.Accounts[i]
		a.Name = strings.TrimSpace(a.Name)
		a.Cookie = strings.TrimSpace(a.Cookie)
		if a.Name == "" || a.Cookie == "" {
			continue
		}
		if a.LocalAppID == "" {
			a.LocalAppID = "582478"
		}
		seen[a.Name] = true
		if prev, exists := s.accs[a.Name]; exists {
			cookieChanged := prev.Cookie != a.Cookie
			if cookieChanged || prev.DeviceID != a.DeviceID || prev.WebID != a.WebID || prev.Note != a.Note || prev.LocalAppID != a.LocalAppID || prev.Proxy != a.Proxy || prev.Priority != a.Priority {
				s.accs[a.Name] = a
				s.pool.SetPriority(a.Name, a.Priority)
				updated = append(updated, a.Name)
				if cookieChanged {
					toEnable = append(toEnable, a.Name)
				}
			}
			continue
		}
		s.accs[a.Name] = a
		s.fromFile[a.Name] = true
		s.pool.Add(pool.Key{Name: a.Name, Key: a.Name, Priority: a.Priority})
		added = append(added, a.Name)
	}
	for name := range s.fromFile {
		if !seen[name] {
			delete(s.accs, name)
			delete(s.fromFile, name)
			removed = append(removed, name)
		}
	}
	s.mu.Unlock()

	for _, name := range toEnable {
		s.pool.Enable(name)
	}
	for _, name := range removed {
		s.pool.Remove(name)
	}

	logf("admin_reload file=%s added=%d updated=%d removed=%d total=%d", path, len(added), len(updated), len(removed), s.pool.Len())
	writeJSON(w, http.StatusOK, map[string]any{
		"added": added, "updated": updated, "removed": removed,
		"total": s.pool.Len(), "healthy": s.pool.Healthy(),
	})
}

// adminSetCookie 更新某账号 Cookie，并自动解除因旧 Cookie 触发的停用/冷却。
func (s *Server) adminSetCookie(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name   string `json:"name"`
		Cookie string `json:"cookie"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "参数错误", "bad_json", "invalid_request_error")
		return
	}
	body.Name = strings.TrimSpace(body.Name)
	body.Cookie = strings.TrimSpace(body.Cookie)
	if body.Name == "" || body.Cookie == "" {
		writeErr(w, http.StatusBadRequest, "name/cookie 不能为空", "bad_request", "invalid_request_error")
		return
	}
	s.mu.Lock()
	a, ok := s.accs[body.Name]
	if ok {
		a.Cookie = body.Cookie
		s.accs[body.Name] = a
	} else {
		a = config.Account{Name: body.Name, Cookie: body.Cookie, LocalAppID: "582478"}
		s.accs[body.Name] = a
		s.pool.Add(pool.Key{Name: a.Name, Key: a.Name, Priority: a.Priority})
	}
	s.mu.Unlock()
	s.pool.Enable(body.Name)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "name": body.Name})
}

// adminEnable 人工恢复被自动停用或冷却中的账号。
func (s *Server) adminEnable(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if name == "" {
		writeErr(w, http.StatusBadRequest, "缺少 name", "bad_request", "invalid_request_error")
		return
	}
	if !s.pool.Enable(name) {
		writeErr(w, http.StatusNotFound, "账号不存在: "+name, "not_found", "invalid_request_error")
		return
	}
	logf("admin_enable name=%s", name)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "name": name, "healthy": s.pool.Healthy()})
}

// adminDelete 停用某账号（从池中移除；Cookie 保留在文件里由面板管理）。
func (s *Server) adminDelete(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	if name == "" {
		writeErr(w, http.StatusBadRequest, "缺少 name", "bad_request", "invalid_request_error")
		return
	}
	s.mu.Lock()
	delete(s.accs, name)
	delete(s.fromFile, name)
	s.mu.Unlock()
	s.pool.Remove(name)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": name, "total": s.pool.Len()})
}

// loadAccountsFile 启动时把 accounts.json 里的账号装进池子（重启不丢号）。
func (s *Server) loadAccountsFile() {
	raw, err := os.ReadFile(s.accountsPath())
	if err != nil {
		return
	}
	var f accountsFile
	if json.Unmarshal(raw, &f) != nil {
		return
	}
	n := 0
	s.mu.Lock()
	for i := range f.Accounts {
		a := f.Accounts[i]
		a.Name = strings.TrimSpace(a.Name)
		a.Cookie = strings.TrimSpace(a.Cookie)
		if a.Name == "" || a.Cookie == "" {
			continue
		}
		if a.LocalAppID == "" {
			a.LocalAppID = "582478"
		}
		if _, exists := s.accs[a.Name]; exists {
			continue
		}
		s.accs[a.Name] = a
		s.fromFile[a.Name] = true
		s.pool.Add(pool.Key{Name: a.Name, Key: a.Name, Priority: a.Priority})
		n++
	}
	s.mu.Unlock()
	if n > 0 {
		logf("startup_accounts loaded=%d total=%d", n, s.pool.Len())
		s.loadPoolState()
	}
}


// adminReloadModels 从 config.json 热重载模型清单、别名与上下文/思考强度参数。
func (s *Server) adminReloadModels(w http.ResponseWriter, r *http.Request) {
	cfgPath := strings.TrimSpace(os.Getenv("DOUBAO2API_CONFIG"))
	if cfgPath == "" {
		cfgPath = "/data/config.json"
	}
	loaded, err := config.Load(cfgPath)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "重新加载配置失败: "+err.Error(), "config_reload_error", "invalid_request_error")
		return
	}
	cur := s.modelsSnapshot()
	next := newModelSnapshot(loaded, cur.DefaultModel())
	s.modelSnap.Store(next)
	logf("admin reload-models ok: models=%d aliases=%d", len(next.models), len(next.modelAliases))
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"total": len(next.models),
	})
}
