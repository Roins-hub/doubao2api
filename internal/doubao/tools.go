package doubao

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	ToolCallOpenTag  = "<doubao_tool_call>"
	ToolCallCloseTag = "</doubao_tool_call>"
)

// ToolDef 统一工具定义（兼容 OpenAI Chat / OpenAI Responses / Anthropic / MCP 工具）。
type ToolDef struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// OpenAITool OpenAI /v1/chat/completions 请求中的 tools 项。
type OpenAITool struct {
	Type     string `json:"type"`
	Function *struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function,omitempty"`
	// 兼容平铺格式（Responses 风格）
	Name        string          `json:"name,omitempty"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// OpenAIToolCall OpenAI assistant 消息中的 tool_calls 项。
type OpenAIToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// ParsedToolCall 从模型输出中拦截解析出的工具调用。
type ParsedToolCall struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// ConvertOpenAITools 把 OpenAI tools 列表归一化为 ToolDef 列表。
func ConvertOpenAITools(in []OpenAITool) []ToolDef {
	if len(in) == 0 {
		return nil
	}
	out := make([]ToolDef, 0, len(in))
	for _, t := range in {
		if t.Function != nil && strings.TrimSpace(t.Function.Name) != "" {
			out = append(out, ToolDef{
				Name:        strings.TrimSpace(t.Function.Name),
				Description: strings.TrimSpace(t.Function.Description),
				Parameters:  t.Function.Parameters,
			})
		} else if strings.TrimSpace(t.Name) != "" {
			out = append(out, ToolDef{
				Name:        strings.TrimSpace(t.Name),
				Description: strings.TrimSpace(t.Description),
				Parameters:  t.Parameters,
			})
		}
	}
	return out
}

// ParseToolChoice 规范化 OpenAI / Anthropic 的 tool_choice：返回 ("auto"|"none"|"required"|"tool:<name>")。
func ParseToolChoice(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "auto"
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		s = strings.ToLower(strings.TrimSpace(s))
		switch s {
		case "none", "required", "auto":
			return s
		case "any":
			return "required"
		default:
			if s != "" {
				return s
			}
			return "auto"
		}
	}
	var obj struct {
		Type     string `json:"type"`
		Name     string `json:"name"`
		Function *struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		switch strings.ToLower(strings.TrimSpace(obj.Type)) {
		case "none":
			return "none"
		case "any", "required":
			return "required"
		case "tool", "function":
			n := strings.TrimSpace(obj.Name)
			if n == "" && obj.Function != nil {
				n = strings.TrimSpace(obj.Function.Name)
			}
			if n != "" {
				return "tool:" + n
			}
			return "required"
		}
	}
	return "auto"
}

func compactSchema(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "{}"
	}
	var buf bytes.Buffer
	if json.Compact(&buf, raw) == nil && buf.Len() > 0 {
		s := buf.String()
		if len([]rune(s)) > 1600 {
			r := []rune(s)
			return string(r[:1600]) + "..."
		}
		return s
	}
	return "{}"
}

func trimRunes(s string, max int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= max {
		return string(r)
	}
	return string(r[:max]) + "…"
}

// BuildToolPrompt 构造客户端工具/MCP 调用协议提示词（替代普通无工具约束）。
func BuildToolPrompt(tools []ToolDef, toolChoice string) string {
	if len(tools) == 0 || toolChoice == "none" {
		return ""
	}
	var b strings.Builder
	b.WriteString("[API工具调用协议]\n")
	b.WriteString("1. 严禁调用豆包内置的本地/云端工具、技能文档（skill）、文件读写、终端命令或沙箱环境。\n")
	b.WriteString("2. 你可以调用下方 <available_tools> 中由外部客户端（含本地工具与 MCP 工具）提供的工具。\n")
	b.WriteString("3. 当需要调用工具时，必须且只能按如下精确 XML 格式输出（可连续输出多个以并行调用），输出完工具调用块后请立刻结束本轮回复，不要编造工具返回结果：\n")
	b.WriteString(ToolCallOpenTag + "\n")
	b.WriteString(`{"name": "工具名", "arguments": {"参数名": "参数值"}}` + "\n")
	b.WriteString(ToolCallCloseTag + "\n")
	b.WriteString("4. arguments 必须是合法 JSON 对象（字符串内反斜杠如 \\\\s、\\\\d、\\\\n 请双写转义），工具名必须与 <available_tools> 完全一致（保留所有下划线如 __），不要在标签外重复输出 JSON；若不需要调用工具，请直接用纯文本回答，不要输出 " + ToolCallOpenTag + " 标签。\n")

	if toolChoice == "required" {
		b.WriteString("5. 【强制要求】本轮必须至少调用一个 <available_tools> 中的工具。\n")
	} else if strings.HasPrefix(toolChoice, "tool:") {
		target := strings.TrimPrefix(toolChoice, "tool:")
		b.WriteString(fmt.Sprintf("5. 【强制要求】本轮必须调用工具 %q。\n", target))
	}

	b.WriteString("\n<available_tools>\n")
	for _, t := range tools {
		b.WriteString("- name: " + t.Name + "\n")
		if d := trimRunes(t.Description, 360); d != "" {
			b.WriteString("  description: " + strings.ReplaceAll(d, "\n", " ") + "\n")
		}
		b.WriteString("  parameters: " + compactSchema(t.Parameters) + "\n")
	}
	b.WriteString("</available_tools>\n\n")
	return b.String()
}

// ToolStreamFilter 流式拦截 <doubao_tool_call>...</doubao_tool_call>，
// 普通文本零延迟透传，仅在疑似标签边界或标签内部缓冲。
type ToolStreamFilter struct {
	allowed  map[string]bool
	idPrefix string
	inTag    bool
	pending  string
	calls    []ParsedToolCall
	seq      int
}

// NewToolStreamFilter 构造流式工具调用过滤器。
func NewToolStreamFilter(tools []ToolDef, idPrefix string) *ToolStreamFilter {
	allowed := make(map[string]bool, len(tools))
	for _, t := range tools {
		if t.Name != "" {
			allowed[t.Name] = true
		}
	}
	if idPrefix == "" {
		idPrefix = "call_"
	}
	return &ToolStreamFilter{
		allowed:  allowed,
		idPrefix: idPrefix,
	}
}

func (f *ToolStreamFilter) nextID() string {
	f.seq++
	return fmt.Sprintf("%s%s_%d", f.idPrefix, strings.ReplaceAll(uuid()[:12], "-", ""), f.seq)
}

// Feed 喂入一段增量文本，返回可安全立即下发给客户端的普通文本。
func (f *ToolStreamFilter) Feed(chunk string) string {
	if chunk == "" {
		return ""
	}
	f.pending += chunk
	var out strings.Builder

	for {
		if !f.inTag {
			idx := strings.Index(f.pending, ToolCallOpenTag)
			if idx >= 0 {
				out.WriteString(f.pending[:idx])
				f.pending = f.pending[idx+len(ToolCallOpenTag):]
				f.inTag = true
				continue
			}
			// 检查尾部是否可能是 <doubao_tool_call> 的前缀
			keep := partialPrefixLen(f.pending, ToolCallOpenTag)
			if keep < len(f.pending) {
				out.WriteString(f.pending[:len(f.pending)-keep])
				f.pending = f.pending[len(f.pending)-keep:]
			}
			break
		}
		// inTag == true：寻找结束标签
		endIdx := strings.Index(f.pending, ToolCallCloseTag)
		if endIdx < 0 {
			break
		}
		rawBody := f.pending[:endIdx]
		f.pending = f.pending[endIdx+len(ToolCallCloseTag):]
		f.inTag = false
		parsed := f.parsePayload(rawBody)
		if len(parsed) > 0 {
			f.calls = append(f.calls, parsed...)
		} else {
			// 解析失败则原样退回文本，避免丢信息
			out.WriteString(ToolCallOpenTag)
			out.WriteString(rawBody)
			out.WriteString(ToolCallCloseTag)
		}
	}
	return out.String()
}

// Flush 流结束时刷新残留缓冲并返回所有拦截到的工具调用。
func (f *ToolStreamFilter) Flush() (string, []ParsedToolCall) {
	rem := ""
	if f.inTag {
		if parsed := f.parsePayload(f.pending); len(parsed) > 0 {
			f.calls = append(f.calls, parsed...)
		} else {
			rem = ToolCallOpenTag + f.pending
		}
	} else {
		rem = f.pending
	}
	f.pending = ""
	f.inTag = false
	return rem, f.calls
}

// ExtractToolCalls 非流式一次性提取普通文本与工具调用列表。
func ExtractToolCalls(full string, tools []ToolDef, idPrefix string) (string, []ParsedToolCall) {
	f := NewToolStreamFilter(tools, idPrefix)
	s1 := f.Feed(full)
	s2, calls := f.Flush()
	return strings.TrimSpace(s1 + s2), calls
}

func partialPrefixLen(s, tag string) int {
	max := len(tag) - 1
	if len(s) < max {
		max = len(s)
	}
	for n := max; n >= 1; n-- {
		if strings.HasSuffix(s, tag[:n]) {
			return n
		}
	}
	return 0
}

func (f *ToolStreamFilter) parsePayload(raw string) []ParsedToolCall {
	s := strings.TrimSpace(raw)
	// 容错：剥离可能误带的 ```json ... ```
	if strings.HasPrefix(s, "```") {
		if nl := strings.IndexByte(s, '\n'); nl >= 0 {
			s = s[nl+1:]
		}
		s = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), "```"))
	}
	if s == "" {
		return nil
	}

	if calls := f.parseCallJSON(s); len(calls) > 0 {
		return calls
	}
	// 容错修复：模型在 shell/正则命令里常漏转义 \s、\d、\w、\'、\$、真实换行或尾随逗号
	repaired := repairToolJSON(s)
	if calls := f.parseCallJSON(repaired); len(calls) > 0 {
		return calls
	}
	// 容错截取：剥离标签内偶发的前后杂散文字，并尝试补全缺失的末尾闭合花括号
	if sub := extractJSONEnvelope(repaired); sub != "" && sub != repaired {
		if calls := f.parseCallJSON(sub); len(calls) > 0 {
			return calls
		}
	}
	if balanced := balanceTrailingBraces(repaired); balanced != repaired {
		if calls := f.parseCallJSON(balanced); len(calls) > 0 {
			return calls
		}
	}
	return nil
}

func (f *ToolStreamFilter) parseCallJSON(s string) []ParsedToolCall {
	var single rawCallObj
	if json.Unmarshal([]byte(s), &single) == nil && strings.TrimSpace(single.Name) != "" {
		if c, ok := f.normalizeCall(single); ok {
			return []ParsedToolCall{c}
		}
		return nil
	}

	var multi []rawCallObj
	if json.Unmarshal([]byte(s), &multi) == nil && len(multi) > 0 {
		out := make([]ParsedToolCall, 0, len(multi))
		for _, item := range multi {
			if c, ok := f.normalizeCall(item); ok {
				out = append(out, c)
			}
		}
		if len(out) > 0 {
			return out
		}
	}

	// 兼容连续拼接多个 JSON 对象：{...}\n{...}
	dec := json.NewDecoder(strings.NewReader(s))
	var out []ParsedToolCall
	for {
		var item rawCallObj
		if err := dec.Decode(&item); err != nil {
			break
		}
		if c, ok := f.normalizeCall(item); ok {
			out = append(out, c)
		}
	}
	if len(out) > 0 {
		return out
	}
	return nil
}

func isHex4(s string) bool {
	if len(s) != 4 {
		return false
	}
	for i := 0; i < 4; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// repairToolJSON 修复模型在工具调用 JSON 中常见的轻微语法错误：
// 1. 字符串内非法转义（如正则/Shell 里的 \s、\d、\w、\.、\+、\'、\$、\1、非 4 位十六进制 \u 等）自动补为 \\X；
// 2. 字符串内未转义的真实换行/回车/制表符及控制字符自动转为 \n/\r/\t/\u00XX；
// 3. 对象/数组末尾多余的尾随逗号自动剔除。
func repairToolJSON(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 16)
	inStr := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !inStr {
			if ch == '"' {
				inStr = true
				b.WriteByte(ch)
				continue
			}
			if ch == ',' {
				j := i + 1
				for j < len(s) && (s[j] == ' ' || s[j] == '\t' || s[j] == '\r' || s[j] == '\n') {
					j++
				}
				if j < len(s) && (s[j] == '}' || s[j] == ']') {
					continue
				}
			}
			b.WriteByte(ch)
			continue
		}
		if ch == '"' {
			inStr = false
			b.WriteByte(ch)
			continue
		}
		if ch == '\\' {
			if i+1 >= len(s) {
				b.WriteString(`\\`)
				continue
			}
			next := s[i+1]
			switch next {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				b.WriteByte('\\')
				b.WriteByte(next)
				i++
			case 'u':
				if i+5 < len(s) && isHex4(s[i+2:i+6]) {
					b.WriteString(s[i : i+6])
					i += 5
				} else {
					b.WriteString(`\\u`)
					i++
				}
			default:
				// 只把非法单反斜杠补成双反斜杠，不吞掉 next，让下一次循环按正常规则转义控制字符（如 \n/\r/\t）
				b.WriteString(`\\`)
			}
			continue
		}
		switch ch {
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if ch < 0x20 {
				b.WriteString(fmt.Sprintf(`\u%04x`, ch))
			} else {
				b.WriteByte(ch)
			}
		}
	}
	return b.String()
}

func extractJSONEnvelope(s string) string {
	start := strings.IndexAny(s, "{[")
	if start < 0 {
		return ""
	}
	end := strings.LastIndexAny(s, "}]")
	if end <= start {
		return ""
	}
	return strings.TrimSpace(s[start : end+1])
}

func balanceTrailingBraces(s string) string {
	inStr, esc := false, false
	depth := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inStr {
			if esc {
				esc = false
			} else if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
		}
	}
	if !inStr && depth > 0 && depth <= 3 {
		return s + strings.Repeat("}", depth)
	}
	return s
}

type rawCallObj struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Input     json.RawMessage `json:"input"`
}

func (f *ToolStreamFilter) normalizeCall(item rawCallObj) (ParsedToolCall, bool) {
	name := strings.TrimSpace(item.Name)
	if name == "" {
		return ParsedToolCall{}, false
	}
	if len(f.allowed) > 0 && !f.allowed[name] {
		normKey := func(v string) string {
			v = strings.ToLower(strings.TrimSpace(v))
			v = strings.ReplaceAll(v, "_", " ")
			v = strings.ReplaceAll(v, "-", " ")
			return strings.Join(strings.Fields(v), " ")
		}
		want := normKey(name)
		matched := ""
		for cand := range f.allowed {
			if normKey(cand) == want {
				if matched != "" {
					matched = ""
					break
				}
				matched = cand
			}
		}
		if matched == "" {
			return ParsedToolCall{}, false
		}
		name = matched
	}
	argsRaw := item.Arguments
	if len(argsRaw) == 0 {
		argsRaw = item.Input
	}
	args := normalizeJSONArgs(argsRaw)
	return ParsedToolCall{
		ID:        f.nextID(),
		Name:      name,
		Arguments: args,
	}, true
}

func normalizeJSONArgs(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	// 兼容 arguments 被模型写成转义字符串的情况: "{\"city\":\"Beijing\"}"
	var str string
	if json.Unmarshal(raw, &str) == nil {
		str = strings.TrimSpace(str)
		if str == "" {
			return json.RawMessage(`{}`)
		}
		var obj map[string]any
		if json.Unmarshal([]byte(str), &obj) == nil || json.Unmarshal([]byte(repairToolJSON(str)), &obj) == nil {
			if obj == nil {
				return json.RawMessage(`{}`)
			}
			b, _ := json.Marshal(obj)
			return b
		}
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) == nil {
		if obj == nil {
			return json.RawMessage(`{}`)
		}
		b, _ := json.Marshal(obj)
		return b
	}
	return json.RawMessage(`{}`)
}
