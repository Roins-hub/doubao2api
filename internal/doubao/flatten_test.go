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

func TestBuildBodyOmitsLocalSandboxParamsWhenAgentToolsDisabled(t *testing.T) {
	req := &ChatRequest{
		Model:    "minimax-m4",
		Messages: []Msg{{Role: "user", Content: json.RawMessage(`"检查端口"`)}},
	}

	// AgentTools=false（常规 API 模式）：绝不下发 runtime_type=2 / deferred-sandbox / general_task_param
	rawOff, err := BuildBody(req, "person-minimax-m4", BuildOptions{
		WorkMode:   true,
		AgentTools: false,
		Tools: []ToolDef{{
			Name:       "workspace_shell",
			Parameters: json.RawMessage(`{"type":"object"}`),
		}},
	})
	if err != nil {
		t.Fatalf("BuildBody(AgentTools=false) error: %v", err)
	}
	sOff := string(rawOff)
	for _, forbidden := range []string{"general_task_param", "agent_task_param", "deferred-sandbox"} {
		if strings.Contains(sOff, forbidden) {
			t.Fatalf("expected %q omitted when AgentTools=false, got: %s", forbidden, sOff)
		}
	}
	if !strings.Contains(sOff, "可用外部工具：workspace_shell") {
		t.Fatalf("expected trailing external tool hint when tools present")
	}

	// AgentTools=true（开启 agent_bridge）：保留本地桥接所需字段
	rawOn, err := BuildBody(req, "person-minimax-m4", BuildOptions{
		WorkMode:   true,
		AgentTools: true,
	})
	if err != nil {
		t.Fatalf("BuildBody(AgentTools=true) error: %v", err)
	}
	sOn := string(rawOn)
	for _, want := range []string{"general_task_param", "agent_task_param", "localConnectors"} {
		if !strings.Contains(sOn, want) {
			t.Fatalf("expected %q present when AgentTools=true", want)
		}
	}
}

type reasonCollector struct{ parts []string }

func (r *reasonCollector) OnText(string)                   {}
func (r *reasonCollector) OnReasoning(s string)            { r.parts = append(r.parts, s) }
func (r *reasonCollector) OnConversation(string, string)   {}
func (r *reasonCollector) OnFinish(int, string)            {}

func TestPumpDeduplicatesRepeatedReasoningTitles(t *testing.T) {
	sse := strings.Join([]string{
		"event: STREAM_CHUNK",
		`data: {"patch_op":[{"patch_value":{"content_block":[{"block_type":10040,"content":{"thinking_block":{"streaming_title":"分析部署方案"}}}]}}]}`,
		"",
		"event: STREAM_CHUNK",
		`data: {"patch_op":[{"patch_value":{"content_block":[{"block_type":10040,"content":{"thinking_block":{"finish_title":"分析部署方案"}}}]}}]}`,
		"",
		"event: STREAM_CHUNK",
		`data: {"patch_op":[{"patch_value":{"content_block":[{"block_type":10019,"content":{"file_operation_block":{"header":{"summary":"继续处理任务中"}}}}]}}]}`,
		"",
		"event: STREAM_CHUNK",
		`data: {"patch_op":[{"patch_value":{"content_block":[{"block_type":10019,"content":{"file_operation_block":{"header":{"summary":"继续处理任务中"}}}}]}}]}`,
		"",
	}, "\n") + "\n"
	col := &reasonCollector{}
	_ = Pump(strings.NewReader(sse), col)
	got := strings.Join(col.parts, "")
	want := "分析部署方案\n[继续处理任务中]"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
