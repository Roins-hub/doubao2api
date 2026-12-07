package server

import (
	"strings"

	"doubao2api/internal/config"
)

// modelSnapshot 是模型配置（models / default_model / model_aliases / model_params）的不可变快照。
// 请求路径通过 atomic.Pointer 原子读取一份快照，热重载时整体发布新快照，消除并发读写竞争并保证单次请求视图一致。
type modelSnapshot struct {
	defaultModel string
	models       []string
	modelList    []string
	modelAliases map[string]string
	modelParams  map[string]config.ModelParam
}

func newModelSnapshot(cfg *config.Config, fallbackDefault string) *modelSnapshot {
	snap := &modelSnapshot{
		defaultModel: cfg.DefaultModel,
		modelAliases: make(map[string]string, len(cfg.ModelAliases)),
		modelParams:  make(map[string]config.ModelParam, len(cfg.ModelParams)),
	}
	if snap.defaultModel == "" {
		snap.defaultModel = fallbackDefault
	}
	if len(cfg.Models) > 0 {
		snap.models = append([]string(nil), cfg.Models...)
	}
	for k, v := range cfg.ModelAliases {
		snap.modelAliases[k] = v
	}
	for k, p := range cfg.ModelParams {
		cp := p
		if len(p.ReasoningLevels) > 0 {
			cp.ReasoningLevels = append([]string(nil), p.ReasoningLevels...)
		}
		if p.Enabled != nil {
			v := *p.Enabled
			cp.Enabled = &v
		}
		snap.modelParams[k] = cp
	}
	// 预计算对外模型清单（与 config.Config.ModelList 规则一致）
	seen := map[string]bool{}
	add := func(m string) {
		if m == "" || seen[m] {
			return
		}
		seen[m] = true
		snap.modelList = append(snap.modelList, m)
	}
	for _, m := range snap.models {
		add(m)
	}
	if len(snap.modelList) == 0 {
		add(snap.defaultModel)
		for k := range snap.modelAliases {
			add(k)
		}
	}
	return snap
}

func (m *modelSnapshot) DefaultModel() string {
	if m == nil {
		return ""
	}
	return m.defaultModel
}

func (m *modelSnapshot) ModelList() []string {
	if m == nil {
		return nil
	}
	return m.modelList
}

func (m *modelSnapshot) ResolveModel(name string) string {
	if m == nil {
		return name
	}
	if name == "" {
		name = m.defaultModel
	}
	if v, ok := m.modelAliases[name]; ok && v != "" {
		return v
	}
	return name
}

func (m *modelSnapshot) ModelEnabled(name string) bool {
	if m == nil || m.modelParams == nil {
		return true
	}
	if p, ok := m.modelParams[name]; ok && p.Enabled != nil {
		return *p.Enabled
	}
	return true
}

func (m *modelSnapshot) ModelParamFor(modelName, modelKey string) (config.ModelParam, bool) {
	if m == nil || m.modelParams == nil {
		return config.ModelParam{}, false
	}
	if p, ok := m.modelParams[modelName]; ok {
		return p, true
	}
	if p, ok := m.modelParams[modelKey]; ok {
		return p, true
	}
	return config.ModelParam{}, false
}

func (m *modelSnapshot) IsKnownModel(name string) bool {
	if m == nil {
		return false
	}
	if _, ok := m.modelAliases[name]; ok {
		return true
	}
	for _, item := range m.models {
		if item == name {
			return true
		}
	}
	return name == m.defaultModel
}

func (m *modelSnapshot) ParseModelModifiers(rawModel, reasoningMode string) modelModifiers {
	name := strings.TrimSpace(rawModel)
	if name == "" {
		name = m.DefaultModel()
	}
	res := modelModifiers{
		displayModel: name,
		baseModel:    name,
		thinkTag:     strings.EqualFold(reasoningMode, "think_tag"),
	}
	if m.IsKnownModel(name) {
		return res
	}
	suffixes := []struct {
		sfx      string
		effort   string
		thinkTag bool
	}{
		{"-thinking", "5", true},
		{"-think", "5", true},
		{"-no-think", "0", false},
		{"-nothink", "0", false},
		{"-max", "7", false},
		{"-xhigh", "6", false},
		{"-high", "5", false},
		{"-medium", "4", false},
		{"-low", "3", false},
		{"-auto", "8", false},
	}
	lower := strings.ToLower(name)
	for _, item := range suffixes {
		if strings.HasSuffix(lower, item.sfx) && len(name) > len(item.sfx) {
			cand := name[:len(name)-len(item.sfx)]
			if m.IsKnownModel(cand) {
				res.baseModel = cand
				res.effortOverride = item.effort
				if item.thinkTag {
					res.thinkTag = true
				}
				break
			}
		}
	}
	return res
}

func (m *modelSnapshot) ResolveEffort(baseModel, modelKey, requested, defaultEffort string) string {
	fallback := normalizeEffort(defaultEffort)
	if fallback == "" {
		fallback = "5"
	}
	mp, ok := m.ModelParamFor(baseModel, modelKey)
	if !ok || len(mp.ReasoningLevels) == 0 {
		return effortOr(requested, fallback)
	}
	supported := make([]string, 0, len(mp.ReasoningLevels))
	supportedSet := map[string]bool{}
	for _, lv := range mp.ReasoningLevels {
		if code := normalizeEffort(lv); code != "" && !supportedSet[code] {
			supportedSet[code] = true
			supported = append(supported, code)
		}
	}
	defCode := normalizeEffort(mp.DefaultEffort)
	if defCode == "" || (len(supported) > 0 && !supportedSet[defCode]) {
		if supportedSet[fallback] {
			defCode = fallback
		} else if len(supported) > 0 {
			defCode = supported[0]
		} else {
			defCode = fallback
		}
	}
	if requested == "" {
		return defCode
	}
	if requested == "0" || supportedSet[requested] {
		return requested
	}
	if requested == "8" {
		return defCode
	}
	reqInt := int(requested[0] - '0')
	best := defCode
	bestDist := 99
	for _, c := range supported {
		if c == "8" || len(c) != 1 {
			continue
		}
		ci := int(c[0] - '0')
		d := ci - reqInt
		if d < 0 {
			d = -d
		}
		if d < bestDist || (d == bestDist && ci > int(best[0]-'0')) {
			bestDist = d
			best = c
		}
	}
	return best
}

func (s *Server) modelsSnapshot() *modelSnapshot {
	if snap := s.modelSnap.Load(); snap != nil {
		return snap
	}
	return newModelSnapshot(s.cfg, "")
}
