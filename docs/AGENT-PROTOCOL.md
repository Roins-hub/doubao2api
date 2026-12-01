# 豆包客户端 Agent 协议（抓包实证）

> 抓包环境：豆包 PC 客户端 `2.38.20`，工作模式（`agent_mode=1`），mitmproxy 解密。
> 结论：**工作模式是一个"服务端规划 + 客户端执行"的本地 agent 循环**，工具在用户机器上执行，
> 且回传结果**不需要设备签名**（body 只有 `sandbox_id` + `tool_result`）。

## 一、循环总览

```
① POST /chat/completion            (option.agent_mode=1)     → SSE 文本/思考流
② POST /alice/office/tool_local/msg/ack     {msg_ids:[...]}   ← 拉取服务端下发的 cmd_call
③ 客户端本地执行 cmd_call（Bash / Read / local.workspace.apply …）
④ POST /alice/office/tool_local/upload_tool_call_result   {sandbox_id, tool_result}
⑤ POST /alice/office/tool_local/msg/complete  {msg_id:...}    ← 标记该条消息处理完
   回到 ②，直到 SSE 结束
```

消息按 `agent_meta.msg_id` 递增：`<agent_id>:<device_id>:<aid>:message:<seq>`。

## 二、服务端下发的 cmd_call

`msg/ack` 返回 `data.msgs[].body.cmd_call`：

```json
{
  "agent_meta": {
    "agent_id": "9955f462-ed80-11f1-931d-3bef0f55c403",
    "agent_type": "main_agent",
    "agent_workspace": "C:\\...\\Doubao\\User Data\\Default\\.doubao\\agent_mode\\workspace",
    "project_directory": "C:\\Users\\<user>\\Doubao\\chats\\2026-12-01\\new-chat-1",
    "conversation_id": "38457801171098114",
    "msg_id": "9955f462-...:516123382026122:582478:message:0",
    "sandbox_id": "sandbox-76a11bf8-4d16-4aa4-9a69-953b5995a364",
    "sandbox_auth_type": 1,
    "seq": 0,
    "unique_key": "9955f462-ed80-11f1-931d-3bef0f55c403"
  },
  "id": "init_agent_workspace_fd8cc5ba-...",
  "name": "local.workspace.apply",
  "input": "{\"request_id\":\"...\",\"workspace\":{\"root\":\"...\",\"session_id\":\"...\",\"agent_id\":\"m_0cwGDrHAO7j\"},\"operations\":[{\"type\":\"ensure_dir\",\"path\":\".sessions/.../memory\"}]}",
  "need_ack": true,
  "option": {},
  "status": 2,
  "type": 6003
}
```

要点：
- `name` 是工具名，`input` 是**JSON 字符串**（不是对象），需要二次解析
- `type: 6003` 表示 cmd_call；`status` 是处理状态（2/4 = 不同阶段）
- `agent_meta.sandbox_id` 由服务端分配，回传结果时必须带同一个
- `agent_meta.project_directory` 就是 agent 的工作目录（工作模式里"项目"的路径）

## 三、客户端回传结果

`POST /alice/office/tool_local/upload_tool_call_result?version_code=20800&...`

```json
{
  "sandbox_id": "sandbox-76a11bf8-4d16-4aa4-9a69-953b5995a364",
  "tool_result": {
    "id": "676bf40e-66fe-48bd-903f-fdac6258ad4b",
    "name": "Bash",
    "content": [{ "type": "text", "text": "Command '...' exited with code 0. stdout: ..." }],
    "isError": false,
    "structured_result": { "data": { "...": "..." } }
  }
}
```

请求头只需 `content-type: application/json` + 登录 Cookie + 客户端 UA，**没有 sign / a_bogus / device_id / key_id**。

另有 v2 端点 `/upload_tool_call_result_v2`，body 相同（实测两种都在用，v1 用于 Bash，v2 见过 Read）。

`Read` 的回传示例（`structured_result.data.read_success_text.body` 是带行号的文本，与 Claude Code 的 Read 工具一致）：

```json
{"id":"a65e7c92-...","name":"Read","isError":false,
 "structured_result":{"data":{"read_success_text":{"body":"1\t---\n2\tname: doubao-map-moa\n..."}}}}
```

## 四、已观测到的工具

| 工具名 | 说明 |
|---|---|
| `Bash` | 在 `project_directory` 下执行命令（实测是 PowerShell 语法） |
| `Read` | 读本地文件，返回带行号文本 |
| `local.workspace.apply` | 工作区文件操作批处理：`ensure_dir` / `ensure_file` / `write_file`（append）等 |
| `skills_package` / `ppt` / `sheet` / `html` / `pdf` / `word` | 技能/文档生成类 |

`local.workspace.apply` 的 `input.operations[]` 形如：

```json
{"type":"write_file","path":".sessions/<conv>/agents/<agent>/system/trajectory.jsonl",
 "mode":"append","content":"{\"role\":\"user\",\"content\":\"...\"}\n","sequence":1796127201629187838}
```

## 五、会话初始化

首轮 `local.workspace.apply` 会带 `harness_params`：

```json
{"sandbox_id":"sandbox-...","session_id":"<conversation_id>",
 "attachments_dir":"...\\.sessions\\<conv>\\attachments",
 "tool_result_per_tool_size":75000,"tool_result_head_size":2048,
 "tool_result_tail_size":2048,"tool_result_truncate":30000,
 "write_enabled":{"agent_extra_dirs":true,"assignment":true,"attachments":true,
                  "board":true,"tool_results":true,"trajectory":true}}
```

并创建目录结构 `.sessions/<conv>/{memory,attachments,agents/<agent>/{scratch,system/{tool-results},socket}}`。

## 六、chin / chat 请求

`POST /chat/completion` 顶层：`client_meta` / `messages` / `option` / `user_context` / `ext`，
`option` 共 41 个字段，其中关键：`agent_mode=1`、`model_config`、`general_task_param`、
`connector_info_list`、`sse_recv_event_options`、`unique_key`。
`client_meta` 带 `conversation_id`、`bot_id`、`last_section_id`、`last_message_index`、`local_permissions`。

> `client_meta.local_permissions` 是客户端上报考的权限（定位等），说明权限体系在客户端声明。

## 七、可行性结论

| 问题 | 结论 |
|---|---|
| 工具执行在哪 | **客户端本地**（`project_directory` / `agent_workspace`） |
| 能否自己实现执行器 | 可以；协议是纯 HTTP + Cookie，无签名门槛（就目前版本） |
| 模型会不会"自己"决定用工具 | 会，规划在服务端，客户端只负责执行与回传 |
| 第三方 IDE 能否因此获得真 agent | 可以：网关把 cmd_call 映射成 OpenAI `tool_calls`，本地执行后回传即可 |

### 风险

1. **协议随客户端版本变化**（本项目已因版本改动踩过 QR 失效），需版本探测与降级
2. `sandbox_id` / `msg_id` 生命周期未完全摸清（未测试并发、重连、超时重试）
3. 该路径把官方客户端能力中间人化，账号风险与合规风险自负
