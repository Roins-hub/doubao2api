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

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
