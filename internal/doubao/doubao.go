// Package doubao 实现豆包 /chat/completion 的请求构造与 SSE 事件解析。
//
// 协议要点（来自实抓）：
//   - 正文增量优先取 CHUNK_DELTA 的 {"text": "..."}；
//   - 没有 CHUNK_DELTA 时退回 STREAM_CHUNK 里 block_type=10000 的 text_block.text；
//   - 思考过程是 block_type=10040 的 thinking_block（标题文案）；
//   - 会话 id 从 SSE_ACK 的 ack_client_meta 取；
//   - 收尾看 SSE_REPLY_END.end_type，end_type=1 且 msg_finish_attr.brief 是完整答案。
package doubao

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"
)

// ---------- 对外请求 ----------

// Msg OpenAI 风格消息。
type Msg struct {
	Role       string           `json:"role"`
	Name       string           `json:"name,omitempty"`
	Content    json.RawMessage  `json:"content"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
	ToolCalls  []OpenAIToolCall `json:"tool_calls,omitempty"`
}

// ChatRequest 客户端请求（只取本网关用得到的字段）。
type ChatRequest struct {
	Model       string          `json:"model"`
	Messages    []Msg           `json:"messages"`
	Stream              bool            `json:"stream"`
	MaxTokens           int             `json:"max_tokens"`
	MaxCompletionTokens int             `json:"max_completion_tokens"`
	Temperature         *float64        `json:"temperature"`
	TopP        *float64        `json:"top_p"`
	User        string          `json:"user"`
	Metadata    map[string]any  `json:"metadata"`
	StreamOpts  *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	ReasoningEffort string          `json:"reasoning_effort"`
	Tools           []OpenAITool    `json:"tools,omitempty"`
	ToolChoice      json.RawMessage `json:"tool_choice,omitempty"`
}

// Text 提取 content 的纯文本。
func (m Msg) Text() string {
	if len(m.Content) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(m.Content, &s) == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(m.Content, &parts) == nil {
		var b strings.Builder
		for _, p := range parts {
			if p.Text != "" {
				b.WriteString(p.Text)
			}
		}
		return b.String()
	}
	return ""
}

// BuildOptions 工作模式与会话参数。
type BuildOptions struct {
	BotID           string
	ModeID          string
	ReasoningEffort string
	MemoryProfile   string
	TotalWindow     string
	UniqueKey       string // 可选：外部指定 unique_key（agent 桥接用）
	AgentTools      bool   // 为 true 时在 task_input_json.localConnectors 声明本机工具
	EnableSandbox   bool
	Workspace       string
	DeviceName      string
	LocalAppID      string
	LocalDeviceID   string
	WorkMode        bool

	ConversationID  string          // 已有会话则带上
	Flatten         bool            // 首轮把历史拼成一段
	MaxHistoryRunes int             // 首轮/换号压平历史的最大字符预算（<=0 使用默认 DefaultMaxHistoryRunes）
	Images          []UploadedImage // 已上传注册到豆包的图片附件
	Tools           []ToolDef       // 客户端声明的工具/MCP 清单
	ToolChoice      string          // auto / none / required / tool:<name>
}

const (
	// DefaultMaxHistoryRunes 首轮或跨账号切换压平历史时的默认字符预算，避免超长首轮输入触发上游 OpenResty 502。
	DefaultMaxHistoryRunes = 24000
	// CompactRetryHistoryRunes 遭遇上游 502/504 降级重试时收紧的历史字符预算。
	CompactRetryHistoryRunes = 10000
)

// BuildBody 构造 /chat/completion 的请求体。
func BuildBody(req *ChatRequest, modelKey string, o BuildOptions) ([]byte, error) {
	if len(req.Messages) == 0 {
		return nil, fmt.Errorf("messages 不能为空")
	}
	// 收集末尾最新一轮用户输入（兼容纯图片、以及多条并行 role=tool 返回）
	lastTurnStart := len(req.Messages)
	for i := len(req.Messages) - 1; i >= 0; i-- {
		r := strings.ToLower(strings.TrimSpace(req.Messages[i].Role))
		if r == "user" || r == "tool" {
			lastTurnStart = i
		} else {
			break
		}
	}
	// 若末尾不是 user/tool（例如某些兼容客户端），回退查找最后一条 user/tool
	lastTurnEnd := len(req.Messages)
	if lastTurnStart >= len(req.Messages) {
		for i := len(req.Messages) - 1; i >= 0; i-- {
			r := strings.ToLower(strings.TrimSpace(req.Messages[i].Role))
			if r == "user" || r == "tool" {
				lastTurnStart = i
				lastTurnEnd = i + 1
				break
			}
		}
	}

	formatMsgBody := func(m Msg) string {
		var sb strings.Builder
		if t := strings.TrimSpace(m.Text()); t != "" {
			sb.WriteString(t)
		}
		for _, tc := range m.ToolCalls {
			if sb.Len() > 0 {
				sb.WriteString("\n")
			}
			args := strings.TrimSpace(tc.Function.Arguments)
			if args == "" {
				args = "{}"
			}
			sb.WriteString(ToolCallOpenTag + `{"name":`)
			nb, _ := json.Marshal(tc.Function.Name)
			sb.Write(nb)
			sb.WriteString(`,"arguments":` + args + `}` + ToolCallCloseTag)
		}
		return sb.String()
	}

	hasAnyImg := len(o.Images) > 0
	var lastTurnParts []string
	if lastTurnStart < lastTurnEnd {
		for i := lastTurnStart; i < lastTurnEnd; i++ {
			m := req.Messages[i]
			if m.HasImages() {
				hasAnyImg = true
			}
			t := strings.TrimSpace(m.Text())
			if strings.ToLower(strings.TrimSpace(m.Role)) == "tool" {
				hdr := "[工具返回"
				if m.Name != "" {
					hdr += " name=" + m.Name
				}
				if m.ToolCallID != "" {
					hdr += " id=" + m.ToolCallID
				}
				hdr += "]\n"
				lastTurnParts = append(lastTurnParts, hdr+t)
			} else if t != "" {
				lastTurnParts = append(lastTurnParts, t)
			}
		}
	}
	lastUser := strings.Join(lastTurnParts, "\n\n")
	if lastTurnStart >= lastTurnEnd || (lastUser == "" && !hasAnyImg) {
		return nil, fmt.Errorf("缺少 user 消息")
	}
	if lastUser == "" && hasAnyImg {
		lastUser = "请查看图片"
	}

	text := lastUser
	if o.ConversationID == "" && o.Flatten {
		// 首轮或换号：把历史与 system 提示压成一段，并做单条超长摘要与总预算控制，避免超长输入触发上游 502
		maxHist := o.MaxHistoryRunes
		if maxHist <= 0 {
			maxHist = DefaultMaxHistoryRunes
		}
		if hist := flattenHistory(req.Messages, lastTurnStart, maxHist, formatMsgBody); hist != "" {
			text = hist + "用户：" + lastUser
		}
	}

	// 未启用本地 Agent 桥接时：
	// - 携带客户端 tools/MCP 时注入通用工具调用协议（无论是否开启 WorkMode 均生效）；
	// - 工作模式下未携带 tools 时注入纯文本 API 约束，防止模型误调豆包内置沙箱（block_type: 10019）。
	hasClientTools := len(o.Tools) > 0 && o.ToolChoice != "none"
	if !o.AgentTools && strings.TrimSpace(text) != "" {
		if hasClientTools {
			if o.ConversationID == "" {
				text = BuildToolPrompt(o.Tools, o.ToolChoice) + text
			}
			var names []string
			for _, td := range o.Tools {
				if td.Name != "" {
					names = append(names, td.Name)
				}
			}
			toolHint := ""
			if len(names) > 0 {
				if len(names) > 12 {
					names = append(names[:12], "...")
				}
				toolHint = "（可用外部工具：" + strings.Join(names, ", ") + "）"
			}
			reminder := "[重要执行约束] 严禁调用豆包自带的 bash/终端/文件/沙箱/skill 工具（那是豆包自己的隔离容器，不是用户的真实服务器或工作区）。如需执行命令或操作文件，必须且只能直接输出 " + ToolCallOpenTag + `{"name":"工具名","arguments":{...}}` + ToolCallCloseTag + " 调用外部工具" + toolHint + "；若无需调工具，请直接输出纯文本回答。"
			if o.ToolChoice == "required" {
				reminder = "[强制要求] 严禁调用豆包内置沙箱/文件工具；本轮必须至少调用一个外部工具" + toolHint + "，且只能使用 " + ToolCallOpenTag + `{"name":"工具名","arguments":{...}}` + ToolCallCloseTag + " 格式输出。"
			} else if strings.HasPrefix(o.ToolChoice, "tool:") {
				reminder = fmt.Sprintf("[强制要求] 严禁调用豆包内置沙箱/文件工具；本轮必须用 %s 调用外部工具 %q。", ToolCallOpenTag, strings.TrimPrefix(o.ToolChoice, "tool:"))
			}
			text = text + "\n\n" + reminder
		} else if o.WorkMode {
			if o.ConversationID == "" {
				const noBuiltinToolGuard = "[API运行约束] 当前处于纯文本 API 对话环境，严禁调用豆包内置的本地/云端工具、技能文档（skill）、文件读写、终端命令或沙箱环境；请勿读取任何技能说明或创建外部文件，直接把完整回答与代码输出在当前回复正文中。\n\n"
				text = noBuiltinToolGuard + text
			}
			text = text + "\n\n[重要执行约束] 严禁调用豆包内置沙箱、本地设备连接、技能文档或文件读写/交付工具，不要创建外部文件或后台等待，请直接把完整回答与代码输出在当前回复正文中。"
		}
	}

	msgID := uuid()
	localConv := "local_" + randomDigits(16)
	nowMs := nowMillis()

	block := map[string]any{
		"block_type": 10000,
		"content": map[string]any{
			"text_block":     map[string]any{"text": text, "icon_url": "", "icon_url_dark": "", "summary": ""},
			"pc_event_block": "",
		},
		"block_id":      uuid(),
		"parent_id":     "",
		"meta_info":     []any{},
		"append_fields": []any{},
	}

	body := map[string]any{
		"client_meta": map[string]any{
			"local_conversation_id": localConv,
			"conversation_id":       o.ConversationID,
			"bot_id":                o.BotID,
			"last_section_id":       "",
			"last_message_index":    nil,
			"local_permissions": []any{
				map[string]any{"permission_name": "ACCESS_COARSE_LOCATION", "status": 1},
				map[string]any{"permission_name": "ACCESS_FINE_LOCATION", "status": 1},
				map[string]any{"permission_name": "ACCESS_BACKGROUND_LOCATION", "status": 1},
			},
		},
		"messages": []any{map[string]any{
			"local_message_id": msgID,
			"content_block":    buildContentBlocks(block, o.Images),
			"message_status":   0,
		}},
	}

	opt := map[string]any{
		"create_time_ms":             nowMs,
		"answer_with_suggest":        false,
		"agent_mode":                 boolToInt(o.WorkMode),
		"need_deep_think":            10001,
		"unique_key":                 firstNonEmpty(o.UniqueKey, uuid()),
		"start_seq":                  0,
		"need_create_conversation":   o.ConversationID == "",
		"conversation_init_option":   map[string]any{"need_ack_conversation": true},
		"sse_recv_event_options":     map[string]any{"support_chunk_delta": true},
		"support_lazy_fetch_stream":  true,
		"is_old_user":                true,
		"message_storage_type":       0,
		"conversation_mode":          modeInt(o.WorkMode),
	}

	initExt := map[string]any{
		"model_item_key":   modelKey,
		"reasoning_effort": o.ReasoningEffort,
		"mode_id":          o.ModeID,
	}
	taskParam := map[string]any{
		"runtime_type":      2,
		"sandbox_auth_type": 1,
		"device_name":       o.DeviceName,
		"folder_name":       "",
		"local_app_id":      o.LocalAppID,
		"local_device_id":   o.LocalDeviceID,
		"workspace":         o.Workspace,
	}
	// 仅当显式开启本地 Agent 桥接（o.AgentTools=true）时才下发 runtime_type=2 本地桌面任务参数；
	// 否则普通 API 模式下下发 deferred-sandbox 会导致豆包误调内置工具时无限重试连接不存在的本地设备而卡死。
	if o.AgentTools {
		initExt["agent_task_param"] = mustJSONString(taskParam)
	}
	opt["conversation_init_ext"] = initExt

	opt["model_config"] = map[string]any{
		"model_item_key": modelKey,
		"model_extra_params": map[string]any{
			"memory_profile":    o.MemoryProfile,
			"total_window_size": o.TotalWindow,
		},
		"reasoning_effort": atoiSafe(o.ReasoningEffort),
	}
	opt["aggregate_params"] = map[string]any{
		"mention_skill_list":  "[]",
		"mention_plugin_list": "[]",
		"mention_ext":         "[{}]",
		"conversation_mode":   itoa(modeInt(o.WorkMode)),
		"mode_id":             o.ModeID,
		"model_item_key":      modelKey,
		"agent_mode":          itoa(boolToInt(o.WorkMode)),
		"reasoning_effort":    o.ReasoningEffort,
		"provider_id":         "",
	}

	if o.WorkMode {
		optExt := map[string]any{
			"use_deep_think":                "10001",
			"agent_mode":                    "1",
			"is_finish":                     "1",
			"conversation_init_option":      `{"need_ack_conversation":true}`,
			"commerce_credit_config_enable": "0",
		}
		topExt := map[string]any{
			"use_deep_think":                "10001",
			"agent_mode":                    "1",
			"collection_id":                 "",
			"is_finish":                     "1",
			"commerce_credit_config_enable": "0",
			// 首轮特有：客户端会带这两个字段
			"conversation_init_option": mustJSONString(map[string]any{
				"project_id": "", "need_ack_conversation": true,
			}),
			"sub_conv_firstmet_type": "1",
		}
		if o.AgentTools {
			shared := []string{}
			if o.Workspace != "" {
				shared = append(shared, o.Workspace)
			}
			clientOpt := map[string]any{
				"enable_sandbox":     o.EnableSandbox,
				"os":                 "Windows",
				"shared_folder_path": shared,
				"agent_workspace": map[string]any{
					"agent_workspace":   o.Workspace,
					"local_skill_paths": []string{},
				},
				"client_env_id":     uuid(),
				"sandbox_id":        "deferred-sandbox-" + uuid(),
				"workspace":         o.Workspace,
				"sandbox_auth_type": 1,
				"sandbox_env_id":    uuid(),
			}
			gtp := map[string]any{
				"action":                   0,
				"thread_local_message_id":  []string{msgID},
				"client_option":            clientOpt,
				"runtime_type":             2,
				"agent_task_param":         taskParam,
				"agent_task_param_change":  map[string]any{"runtime_changed": false, "device_changed": false, "sandbox_auth_type_changed": false},
				"need_modify_conversation": false,
				"task_input_json": mustJSONString(map[string]any{
					"agents_md":       map[string]any{"files": []any{}, "state": 2},
					"schema_version":  1,
					"home_dir":        homeDir(o.Workspace),
					"project_context": map[string]any{},
					"localConnectors": []any{},
				}),
			}
			opt["general_task_param"] = gtp
			optExt["general_task_param"] = mustJSONString(gtp)
			// 叠加：顶层 ext（实测字段值必须是字符串，否则上游报 710020202 common invalid param）
			gtpTop := map[string]any{
				"action":                  0,
				"thread_local_message_id": []string{msgID},
				"client_option":           clientOpt,
				"runtime_type":            2,
				"agent_task_param":        taskParam,
				"server_do_compare":       true,
				"task_input_json": mustJSONString(map[string]any{
					"agents_md":       map[string]any{"files": []any{}, "state": 2},
					"schema_version":  1,
					"home_dir":        homeDir(o.Workspace),
					"project_context": map[string]any{},
					"pwsh_version":    "7.6.4",
					"localConnectors": localConnectors(o.AgentTools),
				}),
			}
			topExt["general_task_param"] = mustJSONString(gtpTop)
		}
		opt["ext"] = optExt
		body["ext"] = topExt
	}

	// 补齐真实客户端首轮会带的缺省字段（缺了不影响文本，但 agent 循环可能要求）
	optionDefaults := map[string]any{
		"click_clear_context":         false,
		"collect_id":                  "",
		"connector_info_list":         []any{},
		"disable_sse_cache":           false,
		"edit_query_id":               []any{},
		"from_suggest":                false,
		"is_ai_playground":            false,
		"is_audio":                    false,
		"is_from_click_option":        false,
		"is_from_click_softlink":      false,
		"is_regen":                    false,
		"is_replace":                  false,
		"is_select_text":              false,
		"message_from":                0,
		"no_replace_for_regen":        false,
		"queue_client_state":          map[string]any{"queue_enabled": true, "queue_is_empty": true, "queue_submit_mode": 2},
		"recovery_option":             map[string]any{"is_recovery": false, "append_sse_event_scene": 0},
		"regen_instruction":           "",
		"regen_query_id":              []any{},
		"related_deleted_message_ids": map[string]any{},
		"resend_for_regen":            false,
		"scene_type":                  0,
		"select_text_action":          "",
		"send_message_scene":          "",
		"shared_app_id":               "",
		"shared_app_name":             "",
		"tts_switch":                  false,
	}
	for k, v := range optionDefaults {
		if _, ok := opt[k]; !ok {
			opt[k] = v
		}
	}
	body["option"] = opt
	body["user_context"] = []any{}
	if _, ok := opt["ext"]; !ok {
		body["ext"] = map[string]any{"use_deep_think": "10001", "is_finish": "1"}
	}
	return json.Marshal(body)
}

// ---------- SSE 解析 ----------

// Sink 流事件回调。
type Sink interface {
	OnText(string)                  // 正文增量
	OnReasoning(string)             // 思考过程（标题级）
	OnConversation(conv, section string)
	OnFinish(endType int, brief string)
}

// Pump 解析 SSE 并回调。返回 error 表示连接/解析异常。
func Pump(r io.Reader, sink Sink) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var event string
	var data []string
	sawChunkDelta := false
	lastReason := ""

	emitReason := func(t string) {
		t = strings.TrimSpace(t)
		if t == "" || t == lastReason {
			return
		}
		if lastReason != "" {
			sink.OnReasoning("\n" + t)
		} else {
			sink.OnReasoning(t)
		}
		lastReason = t
	}

	dispatch := func() error {
		if event == "" && len(data) == 0 {
			return nil
		}
		payload := strings.Join(data, "\n")
		ev := event
		event, data = "", nil
		if payload == "" {
			return nil
		}
		switch ev {
		case "CHUNK_DELTA":
			var d struct {
				Text string `json:"text"`
			}
			if json.Unmarshal([]byte(payload), &d) == nil && d.Text != "" {
				sawChunkDelta = true
				sink.OnText(d.Text)
			}
		case "STREAM_CHUNK":
			var d struct {
				PatchOp []struct {
					PatchValue struct {
						ContentBlock []struct {
							BlockType int `json:"block_type"`
							Content   struct {
								TextBlock *struct {
									Text string `json:"text"`
								} `json:"text_block"`
								ThinkingBlock *struct {
									StreamingTitle string `json:"streaming_title"`
									FinishTitle    string `json:"finish_title"`
								} `json:"thinking_block"`
								FileOperationBlock *struct {
									Header *struct {
										Summary string `json:"summary"`
									} `json:"header"`
								} `json:"file_operation_block"`
							} `json:"content"`
						} `json:"content_block"`
					} `json:"patch_value"`
				} `json:"patch_op"`
			}
			if json.Unmarshal([]byte(payload), &d) != nil {
				return nil
			}
			for _, op := range d.PatchOp {
				for _, b := range op.PatchValue.ContentBlock {
					switch b.BlockType {
					case 10000:
						if !sawChunkDelta && b.Content.TextBlock != nil && b.Content.TextBlock.Text != "" {
							sink.OnText(b.Content.TextBlock.Text)
						}
					case 10040:
						if b.Content.ThinkingBlock != nil {
							t := b.Content.ThinkingBlock.StreamingTitle
							if t == "" {
								t = b.Content.ThinkingBlock.FinishTitle
							}
							if t != "" {
								emitReason(t)
							}
						}
					case 10019:
						if b.Content.FileOperationBlock != nil && b.Content.FileOperationBlock.Header != nil && b.Content.FileOperationBlock.Header.Summary != "" {
							emitReason("[" + b.Content.FileOperationBlock.Header.Summary + "]")
						}
					}
				}
			}
		case "SSE_ACK":
			var d struct {
				AckClientMeta struct {
					ConversationID string `json:"conversation_id"`
					SectionID      string `json:"section_id"`
				} `json:"ack_client_meta"`
			}
			if json.Unmarshal([]byte(payload), &d) == nil {
				sink.OnConversation(d.AckClientMeta.ConversationID, d.AckClientMeta.SectionID)
			}
		case "SSE_REPLY_END":
			var d struct {
				EndType       int `json:"end_type"`
				MsgFinishAttr struct {
					Brief string `json:"brief"`
				} `json:"msg_finish_attr"`
			}
			if json.Unmarshal([]byte(payload), &d) == nil {
				sink.OnFinish(d.EndType, d.MsgFinishAttr.Brief)
			}
		}
		return nil
	}

	processLine := func(line string) error {
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			return dispatch()
		}
		switch {
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		case strings.HasPrefix(line, ":"):
			// 注释帧
		}
		return nil
	}

	for {
		line, err := br.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				if line != "" {
					if perr := processLine(line); perr != nil {
						return perr
					}
				}
				if ferr := dispatch(); ferr != nil {
					return ferr
				}
				return io.EOF
			}
			return err
		}
		if perr := processLine(line); perr != nil {
			return perr
		}
	}
}

// ---------- 小工具 ----------

func uuid() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}

func randomDigits(n int) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	s := ""
	for i := 0; i < n; i++ {
		s += string(rune('0' + int(b[i%8])%10))
	}
	return s
}

func lastMessage(req *ChatRequest) Msg {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == "user" {
			return req.Messages[i]
		}
	}
	return Msg{}
}

func nowMillis() int64 { return time.Now().UnixMilli() }

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func mustJSONString(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func modeInt(workMode bool) int {
	if workMode {
		return 2
	}
	return 0
}

func itoa(i int) string {
	return fmt.Sprintf("%d", i)
}

func atoiSafe(s string) int {
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + int(c-'0')
	}
	return n
}

func homeDir(workspace string) string {
	if workspace == "" {
		return ""
	}
	if i := strings.Index(workspace, `\Doubao`); i > 0 {
		return workspace[:i]
	}
	return ""
}

// localConnectorID 实测可用的 connector 标识（真实客户端声明本机工具时使用）。
const localConnectorID = "404940288514"

// localTool 一条 MCP 工具声明。
type localTool struct {
	Name         string
	Description  string
	InputSchema  string
	Annotations  string
}

func toolDecl(name, desc, schema, annotations string) map[string]any {
	m := map[string]any{
		"name":        name,
		"description": desc,
		"inputSchema": schema,
		"annotations": annotations,
	}
	return m
}

// localConnectors 生成 task_input_json.localConnectors：把"本客户端能执行哪些工具"告诉服务端。
// 不声明时服务端不会下发 cmd_call（实测：空列表 → 模型只回文本）。
func localConnectors(enabled bool) []any {
	if !enabled {
		return []any{}
	}
	tools := []any{
		toolDecl("Bash", "执行 shell 命令，返回 stdout/stderr 与退出码",
			`{"type":"object","properties":{"command":{"type":"string","description":"要执行的命令"},"description":{"type":"string"}},"required":["command"]}`,
			`{"title":"执行命令","readOnlyHint":false,"destructiveHint":true}`),
		toolDecl("Read", "读取本地文件，返回带行号的文本",
			`{"type":"object","properties":{"path":{"type":"string"},"offset":{"type":"integer"},"limit":{"type":"integer"}},"required":["path"]}`,
			`{"title":"读取文件","readOnlyHint":true}`),
		toolDecl("Write", "写入本地文件（覆盖或新建）",
			`{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}`,
			`{"title":"写入文件","readOnlyHint":false,"destructiveHint":true}`),
		toolDecl("Edit", "按字符串替换修改文件",
			`{"type":"object","properties":{"path":{"type":"string"},"old_string":{"type":"string"},"new_string":{"type":"string"}},"required":["path","old_string","new_string"]}`,
			`{"title":"编辑文件","readOnlyHint":false}`),
		toolDecl("Glob", "按 glob 查找文件",
			`{"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"}},"required":["pattern"]}`,
			`{"title":"查找文件","readOnlyHint":true}`),
		toolDecl("Grep", "按正则搜索文件内容",
			`{"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"}},"required":["pattern"]}`,
			`{"title":"搜索内容","readOnlyHint":true}`),
	}
	return []any{map[string]any{
		"connectorId":  localConnectorID,
		"mcpToolsList": tools,
	}}
}

func buildContentBlocks(textBlock map[string]any, images []UploadedImage) []any {
	if len(images) == 0 {
		return []any{textBlock}
	}
	atts := make([]any, 0, len(images))
	for _, img := range images {
		atts = append(atts, img.Attachment())
	}
	attBlock := map[string]any{
		"block_type":    10052,
		"block_id":      uuid(),
		"parent_id":     "",
		"meta_info":     []any{},
		"extra_info":    map[string]any{},
		"append_fields": []any{},
		"content": map[string]any{
			"attachment_block": map[string]any{"attachments": atts},
			"pc_event_block":   "",
		},
	}
	return []any{attBlock, textBlock}
}

// clipHeadTail 对超长单条历史内容保留头尾摘要，避免单条旧工具输出或长代码撑爆首轮请求体。
func clipHeadTail(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return s
	}
	rs := []rune(s)
	if len(rs) <= maxRunes {
		return s
	}
	if maxRunes < 80 {
		return string(rs[:maxRunes]) + "..."
	}
	head := (maxRunes * 6) / 10
	tail := maxRunes - head
	omitted := len(rs) - head - tail
	if omitted <= 0 {
		return s
	}
	return string(rs[:head]) + fmt.Sprintf("\n...[已省略 %d 字符]...\n", omitted) + string(rs[len(rs)-tail:])
}

// flattenHistory 在首轮或跨号新建会话时压平历史消息：
// 1. system/developer 提示完整保留；
// 2. 历史中的超长 tool / assistant / user 内容按角色做头尾摘要；
// 3. 当总历史超出 maxRunes 时，优先保留最近轮次并折叠更早消息。
func flattenHistory(msgs []Msg, lastTurnStart, maxRunes int, formatMsgBody func(Msg) string) string {
	if lastTurnStart <= 0 {
		return ""
	}
	if maxRunes <= 0 {
		maxRunes = DefaultMaxHistoryRunes
	}
	toolCap, asstCap, userCap := 2000, 3000, 4000
	if maxRunes <= 12000 {
		toolCap, asstCap, userCap = 1000, 1500, 2000
	}

	var sysLines []string
	var turnLines []string
	sysRunes := 0

	for i := 0; i < lastTurnStart; i++ {
		m := msgs[i]
		t := formatMsgBody(m)
		if t == "" {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(m.Role))
		switch role {
		case "system", "developer":
			line := "系统指令：" + t + "\n"
			sysLines = append(sysLines, line)
			sysRunes += utf8.RuneCountInString(line)
		case "user":
			turnLines = append(turnLines, "用户："+clipHeadTail(t, userCap)+"\n")
		case "assistant":
			turnLines = append(turnLines, "助手："+clipHeadTail(t, asstCap)+"\n")
		case "tool":
			prefix := "工具返回"
			if m.Name != "" {
				prefix += "(" + m.Name + ")"
			}
			turnLines = append(turnLines, prefix+"："+clipHeadTail(t, toolCap)+"\n")
		default:
			turnLines = append(turnLines, m.Role+"："+clipHeadTail(t, userCap)+"\n")
		}
	}

	if len(sysLines) == 0 && len(turnLines) == 0 {
		return ""
	}

	turnBudget := maxRunes - sysRunes
	if turnBudget < 2000 {
		turnBudget = 2000
	}

	var keptRev []string
	used := 0
	for i := len(turnLines) - 1; i >= 0; i-- {
		line := turnLines[i]
		n := utf8.RuneCountInString(line)
		if len(keptRev) == 0 {
			if n > turnBudget {
				line = clipHeadTail(strings.TrimSuffix(line, "\n"), turnBudget) + "\n"
				n = utf8.RuneCountInString(line)
			}
			keptRev = append(keptRev, line)
			used += n
			continue
		}
		if used+n > turnBudget {
			break
		}
		keptRev = append(keptRev, line)
		used += n
	}

	dropped := len(turnLines) - len(keptRev)
	var b strings.Builder
	for _, s := range sysLines {
		b.WriteString(s)
	}
	if dropped > 0 {
		b.WriteString(fmt.Sprintf("[已省略更早的 %d 条历史消息]\n", dropped))
	}
	for i := len(keptRev) - 1; i >= 0; i-- {
		b.WriteString(keptRev[i])
	}
	return b.String()
}
