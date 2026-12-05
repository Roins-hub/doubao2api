package doubao

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestToolStreamFilterSplitChunksAndMultiCalls(t *testing.T) {
	tools := []ToolDef{
		{Name: "get_weather", Description: "Query weather", Parameters: json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`)},
		{Name: "mcp__github__list_issues", Description: "List GitHub issues", Parameters: json.RawMessage(`{"type":"object"}`)},
	}
	f := NewToolStreamFilter(tools, "toolu_")
	chunks := []string{
		"我先查一下",
		"天气和问题。<dou",
		"bao_tool_call>\n{\"name\":\"get_weather\",\"arguments\":{\"city\":\"Shanghai\"}}\n</doubao_to",
		"ol_call>\n<doubao_tool_call>{\"name\":\"mcp__github__list_issues\",\"arguments\":\"{\\\"repo\\\":\\\"demo\\\"}\"}</doubao_tool_call>",
	}
	var text strings.Builder
	for _, c := range chunks {
		text.WriteString(f.Feed(c))
	}
	rem, calls := f.Flush()
	text.WriteString(rem)

	if strings.TrimSpace(text.String()) != "我先查一下天气和问题。" {
		t.Fatalf("unexpected text: %q", text.String())
	}
	if len(calls) != 2 {
		t.Fatalf("expected 2 calls, got %d: %+v", len(calls), calls)
	}
	if calls[0].Name != "get_weather" || !strings.HasPrefix(calls[0].ID, "toolu_") {
		t.Fatalf("unexpected call[0]: %+v", calls[0])
	}
	if string(calls[0].Arguments) != `{"city":"Shanghai"}` {
		t.Fatalf("unexpected args[0]: %s", calls[0].Arguments)
	}
	if calls[1].Name != "mcp__github__list_issues" || string(calls[1].Arguments) != `{"repo":"demo"}` {
		t.Fatalf("unexpected call[1]: %+v", calls[1])
	}
}

func TestBuildBodyWithToolsAndToolResults(t *testing.T) {
	req := &ChatRequest{
		Model: "minimax-m4",
		Messages: []Msg{
			{Role: "user", Content: json.RawMessage(`"查北京天气"`)},
			{Role: "assistant", Content: json.RawMessage(`""`), ToolCalls: []OpenAIToolCall{{
				ID: "call_1", Type: "function",
				Function: struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				}{Name: "get_weather", Arguments: `{"city":"Beijing"}`},
			}}},
			{Role: "tool", Name: "get_weather", ToolCallID: "call_1", Content: json.RawMessage(`"晴 22°C"`)},
		},
	}
	body, err := BuildBody(req, "minimax_m4", BuildOptions{
		WorkMode: true,
		Flatten:  true,
		Tools:    []ToolDef{{Name: "get_weather", Description: "天气查询"}},
	})
	if err != nil {
		t.Fatalf("BuildBody failed: %v", err)
	}
	s := string(body)
	if !strings.Contains(s, "available_tools") || !strings.Contains(s, "get_weather") || !strings.Contains(s, "晴 22°C") {
		t.Fatalf("missing expected tool context in body: %s", s[:min(len(s), 600)])
	}
}

func TestToolStreamFilterRepairsInvalidJSONEscapesAndNewlines(t *testing.T) {
	tools := []ToolDef{{Name: "workspace_shell"}}

	// 1. 实测真实场景：grep 正则里包含非法 JSON 转义 \s
	raw1 := `<doubao_tool_call>{"name":"workspace_shell","arguments":{"command":"echo '=== count ==='; grep -c -E '^\s+--[a-z0-9-]+:' /var/www/doubao/index.html; echo DONE"}}</doubao_tool_call>`
	text1, calls1 := ExtractToolCalls(raw1, tools, "call_")
	if text1 != "" || len(calls1) != 1 || calls1[0].Name != "workspace_shell" {
		t.Fatalf("case1 failed: text=%q calls=%+v", text1, calls1)
	}
	var args1 map[string]string
	if err := json.Unmarshal(calls1[0].Arguments, &args1); err != nil {
		t.Fatalf("case1 invalid arguments json: %v (%s)", err, string(calls1[0].Arguments))
	}
	if !strings.Contains(args1["command"], `grep -c -E '^\s+--[a-z0-9-]+:'`) {
		t.Fatalf("case1 regex corrupted: %q", args1["command"])
	}

	// 2. 未转义的真实换行 + 尾随逗号 + \d/\w/\'/\$
	raw2 := "<doubao_tool_call>{\"name\":\"workspace_shell\",\"arguments\":{\"command\":\"cat > a.sh <<'EOF'\ngrep -E '\\d+\\w+' $HOME\nEOF\",},}</doubao_tool_call>"
	text2, calls2 := ExtractToolCalls(raw2, tools, "call_")
	if text2 != "" || len(calls2) != 1 {
		t.Fatalf("case2 failed: text=%q calls=%+v", text2, calls2)
	}
	var args2 map[string]string
	if err := json.Unmarshal(calls2[0].Arguments, &args2); err != nil || !strings.Contains(args2["command"], "\n") {
		t.Fatalf("case2 args=%+v err=%v", args2, err)
	}

	// 3. 连续两个 JSON 对象 + 缺失末尾花括号
	raw3 := `<doubao_tool_call>{"name":"workspace_shell","arguments":{"command":"ls -la"}}` + "\n" + `{"name":"workspace_shell","arguments":{"command":"pwd"}}</doubao_tool_call>`
	text3, calls3 := ExtractToolCalls(raw3, tools, "call_")
	if text3 != "" || len(calls3) != 2 {
		t.Fatalf("case3 multi-object failed: text=%q calls=%+v", text3, calls3)
	}
	raw4 := `<doubao_tool_call>{"name":"workspace_shell","arguments":{"command":"ls -la"}</doubao_tool_call>`
	text4, calls4 := ExtractToolCalls(raw4, tools, "call_")
	if text4 != "" || len(calls4) != 1 {
		t.Fatalf("case4 missing trailing brace failed: text=%q calls=%+v", text4, calls4)
	}

	// 4. 已正确转义的 \\s 绝不能被二次转义
	raw5 := `<doubao_tool_call>{"name":"workspace_shell","arguments":{"command":"grep '\\s+'"}}</doubao_tool_call>`
	text5, calls5 := ExtractToolCalls(raw5, tools, "call_")
	if text5 != "" || len(calls5) != 1 {
		t.Fatalf("case5 failed: text=%q calls=%+v", text5, calls5)
	}
	var args5 map[string]string
	_ = json.Unmarshal(calls5[0].Arguments, &args5)
	if args5["command"] != `grep '\s+'` {
		t.Fatalf("case5 double-escaped: got %q", args5["command"])
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
