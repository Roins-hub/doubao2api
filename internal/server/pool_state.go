package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"doubao2api/internal/pool"
)

var poolStateFileMu sync.Mutex

func (s *Server) poolStatePath() string {
	if p := strings.TrimSpace(os.Getenv("DOUBAO2API_POOL_STATE")); p != "" {
		return p
	}
	return filepath.Join(filepath.Dir(s.usagePath()), "pool_state.json")
}

// loadPoolState 启动时从持久化文件恢复账号的额度冷却、限流冷却与停用状态。
func (s *Server) loadPoolState() {
	path := s.poolStatePath()
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var states map[string]pool.PersistedState
	if err := json.Unmarshal(raw, &states); err != nil || len(states) == 0 {
		return
	}
	if n := s.pool.RestoreState(states); n > 0 {
		logf("pool_state restored=%d path=%s", n, path)
	}
}

// savePoolState 原子持久化当前号池的冷却与停用状态，避免网关重启后丢失 7 天额度冷却。
func (s *Server) savePoolState() {
	path := s.poolStatePath()
	poolStateFileMu.Lock()
	defer poolStateFileMu.Unlock()
	states := s.pool.ExportState()
	raw, err := json.MarshalIndent(states, "", "  ")
	if err != nil {
		return
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}
