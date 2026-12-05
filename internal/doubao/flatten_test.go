package doubao

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestBuildBodyFlattenCompactsHugeHistory(t *testing.T) {
	hugeAsst := "HEAD_HTML_" + strings.Repeat("<div>line</div>", 1200) + "_TAIL_HTML"
	hugeTool := "HEAD_TOOL_" + strings.Repeat("log line\n", 900) + "_TAIL_TOOL"
	latestUser := "LAST_USER_" + strings.Repeat("重要内容", 1500) + "_END_USER"

	mkMsg := func(role, name, text string) Msg {
		b, _ := json.Marshal(text)
		return Msg{Role: role, Name: name, Content: b}
	}

	req := &ChatRequest{
		Model: "minimax-m4",
		Messages: []Msg{
			mkMsg("system", "", "SYSTEM_RULE_KEEP_INTACT"),
			mkMsg("user", "", "第一轮问题"),
			mkMsg("assistant", "", hugeAsst),
			mkMsg("tool", "workspace_shell", hugeTool),
			mkMsg("user", "", "较近一轮问题"),
			mkMsg("assistant", "", "较近一轮回答"),
			mkMsg("user", "", latestUser),
		},
	}

	raw, err := BuildBody(req, "person-minimax-m4", BuildOptions{
		WorkMode:        true,
		Flatten:         true,
		MaxHistoryRunes: 10000,
	})
	if err != nil {
		t.Fatalf("BuildBody error: %v", err)
	}
	payload := string(raw)

	// system 和当前最新一轮必须完整保留
	if !strings.Contains(payload, "SYSTEM_RULE_KEEP_INTACT") {
		t.Fatalf("system prompt should be preserved")
	}
	if !strings.Contains(payload, "LAST_USER_") || !strings.Contains(payload, "_END_USER") {
		t.Fatalf("latest user turn must be preserved in full")
	}
	// 历史超长内容应被裁剪并带省略提示
	if !strings.Contains(payload, "已省略") {
		t.Fatalf("expected oversized history to be compacted with omission marker")
	}
	if !strings.Contains(payload, "较近一轮回答") {
		t.Fatalf("expected recent history turn to be retained")
	}
	// 总长度应远小于未压缩前的原始体（原始 > 30000 字符）
	if utf8.RuneCountInString(payload) > 22000 {
		t.Fatalf("compacted payload still too large: %d runes", utf8.RuneCountInString(payload))
	}
}

func TestBuildBodyFlattenDropsOldestTurnsWhenExceedingBudget(t *testing.T) {
	mkMsg := func(role, text string) Msg {
		b, _ := json.Marshal(text)
		return Msg{Role: role, Content: b}
	}
	msgs := []Msg{mkMsg("system", "SYS_MUST_STAY")}
	for i := 0; i < 20; i++ {
		msgs = append(msgs,
			mkMsg("user", strings.Repeat("问", 400)),
			mkMsg("assistant", strings.Repeat("答", 400)),
		)
	}
	msgs = append(msgs, mkMsg("user", "LATEST_QUESTION_ONLY"))

	raw, err := BuildBody(&ChatRequest{Model: "minimax-m4", Messages: msgs}, "person-minimax-m4", BuildOptions{
		WorkMode:        true,
		Flatten:         true,
		MaxHistoryRunes: 4000,
	})
	if err != nil {
		t.Fatalf("BuildBody error: %v", err)
	}
	payload := string(raw)
	if !strings.Contains(payload, "SYS_MUST_STAY") || !strings.Contains(payload, "LATEST_QUESTION_ONLY") {
		t.Fatalf("must preserve system and latest user turn")
	}
	if !strings.Contains(payload, "已省略更早的") {
		t.Fatalf("expected oldest turns to be folded when exceeding budget")
	}
}
