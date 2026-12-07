package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"doubao2api/internal/config"
)

// quotaGroup 一个额度窗口（如「活动赠送额度」）。
type quotaGroup struct {
	Name    string  `json:"name"`
	Total   float64 `json:"total"`
	Used    float64 `json:"used"`
	Percent float64 `json:"percent"`
	EndTime int64   `json:"end_time"`
}

// quotaResult 剩余额度汇总。
type quotaResult struct {
	Account   string       `json:"account"`
	Total     float64      `json:"total"`
	Used      float64      `json:"used"`
	Remaining float64      `json:"remaining"`
	Percent   float64      `json:"percent"`
	Groups    []quotaGroup `json:"groups"`
	Error     string       `json:"error,omitempty"`

	// 以下仅供额度耗尽核验使用（不输出到面板）
	windows            []quotaWindow
	remainingAmount    float64
	hasRemainingAmount bool
}

// quotaWindow 豆包额度接口中的单个窗口（data.<section>.window_limit_groups[].window_limits[]）。
type quotaWindow struct {
	Section      string
	FeatureGroup string
	Total        float64
	Used         float64
	StartMs      int64
	EndMs        int64
}

// chatQuotaSections / chatQuotaFeatureGroups 是已在真实接口返回中核实、由普通对话消耗的额度池
// （二者剩余之和等于 quota_remaining_amount）。未列出的分区/额度组视为「归属无法确认」，
// 不会被用来确认长期冷却。
var chatQuotaSections = map[string]bool{
	"window_limit_section":    true,
	"incentive_quota_section": true,
}

var chatQuotaFeatureGroups = map[string]bool{
	"monthly_quota":                true,
	"doubao_activity_reward_quota": true,
}

// applicable 判断窗口是否限制普通对话且在 now 时仍然有效。
func (w quotaWindow) applicable(nowMs int64) bool {
	if !chatQuotaSections[w.Section] || !chatQuotaFeatureGroups[w.FeatureGroup] || w.Total <= 0 {
		return false
	}
	if w.StartMs > 0 && w.StartMs > nowMs {
		return false
	}
	if w.EndMs > 0 && w.EndMs <= nowMs {
		return false
	}
	return true
}

// extractQuotaWindows 按真实结构解析 data.<section>.window_limit_groups[].window_limits[]，保留分区与额度组归属。
func extractQuotaWindows(data map[string]any) []quotaWindow {
	var out []quotaWindow
	for section, sv := range data {
		sec, ok := sv.(map[string]any)
		if !ok {
			continue
		}
		groups, ok := sec["window_limit_groups"].([]any)
		if !ok {
			continue
		}
		for _, gv := range groups {
			g, ok := gv.(map[string]any)
			if !ok {
				continue
			}
			fg, _ := g["feature_group"].(string)
			limits, _ := g["window_limits"].([]any)
			for _, lv := range limits {
				lm, ok := lv.(map[string]any)
				if !ok {
					continue
				}
				out = append(out, quotaWindow{
					Section:      section,
					FeatureGroup: fg,
					Total:        numOf(lm["total_amount"]),
					Used:         numOf(lm["used_amount"]),
					StartMs:      normalizeEpochMs(int64(numOf(lm["start_time"]))),
					EndMs:        normalizeEpochMs(int64(numOf(lm["end_time"]))),
				})
			}
		}
	}
	return out
}

func normalizeEpochMs(ts int64) int64 {
	if ts > 0 && ts < 1_000_000_000_000 {
		return ts * 1000
	}
	return ts
}

// queryAccountQuota 调用豆包可信额度接口查询账号真实剩余额度（供面板与额度耗尽二次核验共用）。
func (s *Server) queryAccountQuota(ctx context.Context, acct config.Account) (quotaResult, error) {
	out := quotaResult{Account: acct.Name}
	if acct.Cookie == "" {
		out.Error = "没有可用账号"
		return out, fmt.Errorf("empty cookie")
	}
	dev := acct.DeviceID
	if dev == "" {
		dev = shortHash(acct.Cookie)
	}
	u, err := url.Parse(s.upstreamOrigin() + "/alice/commerce/sale/subscription/quota/summary/")
	if err != nil {
		out.Error = err.Error()
		return out, err
	}
	q := u.Query()
	for k, v := range s.cfg.Upstream.Query {
		q.Set(k, v)
	}
	q.Set("device_id", dev)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader([]byte("{}")))
	if err != nil {
		out.Error = err.Error()
		return out, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Referer", "https://www.doubao.com/")
	req.Header.Set("User-Agent", s.cfg.Upstream.UserAgent)
	req.Header.Set("Cookie", acct.Cookie)
	if csrf := extractCookieValue(acct.Cookie, "passport_csrf_token"); csrf != "" {
		req.Header.Set("X-Tt-Passport-Csrf-Token", csrf)
	}

	resp, err := s.httpClientFor(acct).Do(req)
	if err != nil {
		out.Error = err.Error()
		return out, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		out.Error = "上游 " + resp.Status + ": " + truncate(string(raw), 120)
		return out, fmt.Errorf("quota http %d", resp.StatusCode)
	}

	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		out.Error = "解析失败: " + err.Error()
		return out, err
	}
	if data, ok := payload["data"].(map[string]any); ok {
		collectQuota(data, &out)
		out.windows = extractQuotaWindows(data)
		if rv, ok := data["quota_remaining_amount"]; ok && rv != nil {
			out.remainingAmount = numOf(rv)
			out.hasRemainingAmount = true
		}
	}
	out.Remaining = out.Total - out.Used
	if out.Remaining < 0 {
		out.Remaining = 0
	}
	if out.Total > 0 {
		out.Percent = float64(int(out.Used/out.Total*1000)) / 10
	}
	return out, nil
}

// adminQuota 查询账号额度：POST 豆包 commerce 的 quota/summary。
func (s *Server) adminQuota(w http.ResponseWriter, r *http.Request) {
	wantName := r.URL.Query().Get("name")

	var acctQ config.Account
	s.mu.Lock()
	if wantName != "" {
		if a, ok := s.accs[wantName]; ok {
			acctQ = a
			if acctQ.Name == "" {
				acctQ.Name = wantName
			}
		}
	} else {
		for n, a := range s.accs {
			acctQ = a
			if acctQ.Name == "" {
				acctQ.Name = n
			}
			break
		}
	}
	s.mu.Unlock()

	if acctQ.Cookie == "" {
		writeJSON(w, http.StatusOK, quotaResult{Error: "没有可用账号"})
		return
	}
	out, _ := s.queryAccountQuota(r.Context(), acctQ)
	writeJSON(w, http.StatusOK, out)
}

// collectQuota 递归找出所有 window_limits 并累加。
func collectQuota(v any, out *quotaResult) {
	switch t := v.(type) {
	case map[string]any:
		if limits, ok := t["window_limits"].([]any); ok {
			gname, _ := t["feature_group_name"].(string)
			for _, l := range limits {
				lm, ok := l.(map[string]any)
				if !ok {
					continue
				}
				total := numOf(lm["total_amount"])
				used := numOf(lm["used_amount"])
				if total <= 0 && used <= 0 {
					continue
				}
				out.Total += total
				out.Used += used
				out.Groups = append(out.Groups, quotaGroup{
					Name: gname, Total: total, Used: used,
					Percent: numOf(lm["used_percent"]),
					EndTime: int64(numOf(lm["end_time"])),
				})
			}
		}
		for _, child := range t {
			collectQuota(child, out)
		}
	case []any:
		for _, child := range t {
			collectQuota(child, out)
		}
	}
}

// numOf 兼容 JSON 数字与数字字符串。
func numOf(v any) float64 {
	switch t := v.(type) {
	case float64:
		return t
	case json.Number:
		f, _ := t.Float64()
		return f
	case string:
		clean := strings.NewReplacer(",", "", " ", "", "¥", "", "$", "").Replace(t)
		f, err := strconv.ParseFloat(strings.TrimSpace(clean), 64)
		if err == nil {
			return f
		}
	}
	return 0
}
