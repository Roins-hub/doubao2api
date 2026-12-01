// bodydump 开发工具：按当前配置生成 /chat/completion 请求体并打印，
// 用于和真实客户端的抓包请求逐字段对比（见 docs/AGENT-PROTOCOL.md）。
//
//	go run ./cmd/bodydump -config localtest/config.json -prompt "读一下当前目录" -out localtest/our_req.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
)

func main() {
	cfgPath := flag.String("config", "config.json", "config file")
	prompt := flag.String("prompt", "读一下当前项目目录里的文件", "user prompt")
	model := flag.String("model", "deepseek-v4-flash", "model name")
	out := flag.String("out", "", "output json path (empty = stdout)")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}

	req := &doubao.ChatRequest{
		Model:    *model,
		Stream:   true,
		Messages: []doubao.Msg{{Role: "user", Content: json.RawMessage(strJSON(*prompt))}},
	}
	modelKey := cfg.ResolveModel(*model)
	memProfile, winSize := cfg.WorkMode.MemoryProfile, cfg.WorkMode.TotalWindow
	if mp, ok := cfg.ModelParams[*model]; ok {
		if mp.MemoryProfile != "" {
			memProfile = mp.MemoryProfile
		}
		if mp.TotalWindowSize != "" {
			winSize = mp.TotalWindowSize
		}
	}

	body, err := doubao.BuildBody(req, modelKey, doubao.BuildOptions{
		BotID:           cfg.WorkMode.BotID,
		ModeID:          cfg.WorkMode.ModeID,
		ReasoningEffort: cfg.WorkMode.ReasoningEffort,
		MemoryProfile:   memProfile,
		TotalWindow:     winSize,
		EnableSandbox:   cfg.WorkMode.EnableSandbox,
		Workspace:       cfg.WorkMode.Workspace,
		DeviceName:      "DESKTOP-DUMP",
		WorkMode:        cfg.WorkMode.Enabled,
		UniqueKey:       "11111111-2222-3333-4444-555555555555",
	})

	var pretty any
	_ = json.Unmarshal(body, &pretty)
	buf, _ := json.MarshalIndent(pretty, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, buf, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write:", err)
			os.Exit(1)
		}
		fmt.Println("written:", *out, len(buf), "bytes")
		return
	}
	fmt.Println(string(buf))
}

func strJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
