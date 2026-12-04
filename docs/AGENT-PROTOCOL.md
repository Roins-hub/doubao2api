# 豆包客户端 Agent 协议与 MCP 通道（抓包实证）

> [!NOTE]
> **抓包环境**：豆包 PC 客户端 `2.38.20`，工作模式（`agent_mode=1`），mitmproxy HTTPS 解密。  
> **核心结论**：工作模式是一个**「服务端规划 + 客户端执行」**的本地 Agent 循环，工具在用户本机执行，且回传结果**无需设备签名**（请求体仅含 `sandbox_id` + `tool_result`）；此外官方还开放了更干净的**个人 MCP Connector** 通道。

[一、循环总览](#一循环总览) · [二、服务端下发 cmd_call](#二服务端下发的-cmd_call) · [三、客户端回传结果](#三客户端回传结果) · [四、已观测工具](#四已观测到的工具) · [五、会话初始化](#五会话初始化) · [六、请求体结构](#六chatcompletion-请求结构) · [七、可行性与风险](#七可行性与风险) · [八、官方 MCP Connector 通道](#八官方-mcp-connector-通道推荐)

---

## 一、循环总览

```mermaid
sequenceDiagram
    participant Client as 客户端 / 网关
    participant Doubao as 豆包服务端
    Client->>Doubao: ① POST /chat/completion (agent_mode=1)
    Doubao-->>Client: SSE 文本 / 思考流
    loop 直到 SSE 结束
        Client->>Doubao: ② POST /alice/office/tool_local/msg/ack {msg_ids}
        Doubao-->>Client: 下发 cmd_call (Bash / Read / local.workspace.apply …)
        Note over Client: ③ 本地执行工具
        Client->>Doubao: ④ POST /alice/office/tool_local/upload_tool_call_result {sandbox_id, tool_result}
        Client->>Doubao: ⑤ POST /alice/office/tool_local/msg/complete {msg_id}
    end
```

消息按 `agent_meta.msg_id` 递增，格式为：`<agent_id>:<device_id>:<aid>:message:<seq>`。

---

## 二、服务端下发的 `cmd_call`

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

关键要点：
- `name` 为工具名，`input` 是**二次编码的 JSON 字符串**（非对象），需再次 `JSON.parse`。
- `type: 6003` 表示 `cmd_call`；`status` 表示处理阶段（`2` / `4`）。
- `agent_meta.sandbox_id` 由服务端分配，回传结果时必须原样携带。
- `agent_meta.project_directory` 为当前 Agent 的项目工作目录。

---

## 三、客户端回传结果

```http
POST https://www.doubao.com/alice/office/tool_local/upload_tool_call_result?version_code=20800&...
Content-Type: application/json
```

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

- 请求头仅需 `Content-Type: application/json` + 登录 Cookie + 客户端 UA，**无 `sign` / `a_bogus` / `device_id` / `key_id` 签名门槛**。
- 另有 v2 端点 `/upload_tool_call_result_v2`，请求体一致（实测 v1 用于 `Bash`，v2 见于 `Read`）。

`Read` 回传示例（`structured_result.data.read_success_text.body` 为带行号文本，与 Claude Code 的 `Read` 工具一致）：

```json
{
  "id": "a65e7c92-...",
  "name": "Read",
  "isError": false,
  "structured_result": {
    "data": {
      "read_success_text": {
        "body": "1\t---\n2\tname: doubao-map-moa\n..."
      }
    }
  }
}
```

---

## 四、已观测到的工具

| 工具名 | 说明 |
|---|---|
| `Bash` | 在 `project_directory` 下执行命令（Windows 实测为 PowerShell 语法） |
| `Read` | 读取本地文件，返回带行号文本 |
| `local.workspace.apply` | 工作区批处理：`ensure_dir` / `ensure_file` / `write_file`（支持 `append`）等 |
| `skills_package` / `ppt` / `sheet` / `html` / `pdf` / `word` | 技能与文档生成类工具 |

`local.workspace.apply` 的 `input.operations[]` 示例：

```json
{
  "type": "write_file",
  "path": ".sessions/<conv>/agents/<agent>/system/trajectory.jsonl",
  "mode": "append",
  "content": "{\"role\":\"user\",\"content\":\"...\"}\n",
  "sequence": 1796127201629187838
}
```

---

## 五、会话初始化

首轮 `local.workspace.apply` 会附带 `harness_params`：

```json
{
  "sandbox_id": "sandbox-...",
  "session_id": "<conversation_id>",
  "attachments_dir": "...\\.sessions\\<conv>\\attachments",
  "tool_result_per_tool_size": 75000,
  "tool_result_head_size": 2048,
  "tool_result_tail_size": 2048,
  "tool_result_truncate": 30000,
  "write_enabled": {
    "agent_extra_dirs": true,
    "assignment": true,
    "attachments": true,
    "board": true,
    "tool_results": true,
    "trajectory": true
  }
}
```

并初始化如下目录结构：

```text
.sessions/<conv>/
├── memory/
├── attachments/
└── agents/<agent>/
    ├── scratch/
    ├── socket/
    └── system/
        └── tool-results/
```

---

## 六、`/chat/completion` 请求结构

顶层字段包含 `client_meta`、`messages`、`option`、`user_context`、`ext`：
- **`option`**（共 41 个字段）：关键项包括 `agent_mode=1`、`model_config`、`general_task_param`、`connector_info_list`、`sse_recv_event_options`、`unique_key`。
- **`client_meta`**：携带 `conversation_id`、`bot_id`、`last_section_id`、`last_message_index`、`local_permissions`。

> [!NOTE]
> `client_meta.local_permissions` 为客户端主动上报的权限列表（如定位权限），表明权限体系由客户端侧声明。可使用 `cmd/bodydump` 打印当前构造的请求体与真实抓包逐字段比对。

---

## 七、可行性与风险

| 问题 | 实证结论 |
|---|---|
| 工具在哪执行 | **客户端本地**（`project_directory` / `agent_workspace`） |
| 能否自建执行器 | 可以；当前版本为纯 HTTP + Cookie，无额外签名门槛 |
| 模型是否自主决策工具 | 是，规划在服务端完成，客户端仅负责执行与回传 |
| 第三方 IDE 能否接入 | 可以：网关可将 `cmd_call` 桥接为 OpenAI `tool_calls`，本地执行后回传 |

> [!WARNING]
> **已知风险**：
> 1. **版本演进**：私有协议会随客户端版本变化（如 QR 登录已因上游风控失效），需持续做版本探测与降级。
> 2. **状态生命周期**：`sandbox_id` / `msg_id` 在高并发、断线重连与超时重试下的边界行为尚未完全验证。
> 3. **合规提醒**：中间人桥接客户端私有协议存在账号风控风险，请自行评估。

---

## 八、官方 MCP Connector 通道（推荐）

除 `tool_local` 循环外，实测证实豆包支持通过**个人 Connector** 直接接入标准外部 MCP 服务，协议更稳定且无需逆向内部沙箱状态机：

### 1. 网关访问控制与权限边界

网关在 `internal/server/mcp.go` 内置 Streamable HTTP / JSON-RPC 2.0 端点 `POST /mcp`（内置 `Bash` / `Read` / `Write` / `List`），其权限与访问控制如下：

- **工具权限边界**：`Read` / `Write` / `List` 通过 `resolveWithinRoot` 检查传入路径是否超出 `work_mode.workspace`（防 `../` 越界，**此检查不解析符号链接**）；**`Bash` 仅将 `work_mode.workspace` 设为 Shell 起始工作目录（`cmd.Dir`）并受 `mcp.exec_timeout_seconds` 超时限制，不构成文件系统隔离，命令仍拥有网关进程完整的文件与系统访问权限**（需隔离请使用容器或低权限运行用户）。
- **未配置令牌时**：仅允许本机回环地址（`127.0.0.1` / `::1`）访问，直接配置远程 `endpoint` 会被网关返回 `403`（`-32001`）拒绝。
- **配置令牌后**：在 `config.json` 设置 `mcp.token` 或环境变量 `DOUBAO2API_MCP_TOKEN`，所有本机及远程调用均需携带相同令牌（支持 `Authorization: Bearer <token>`、`x-api-key: <token>` 或 `?token=<token>`）；使用 `scripts/mcp_stdio_bridge.py` 时在环境变量设置 `MCP_HTTP_TOKEN`。
- **显式公网放行**：`mcp.allow_public: true` 仅限受信任隔离内网，公网环境禁止开启。

### 2. 注册个人 Connector 示例

远程注册前请先配置强随机 `mcp.token` / `DOUBAO2API_MCP_TOKEN` 并通过受信任 HTTPS 暴露端点（支持自定义请求头时优先使用 `Authorization: Bearer <token>`）：

```http
POST https://www.doubao.com/alice/office/skills/manage/connector/create_personal
Content-Type: application/json

{
  "name": "dsh-bridge",
  "description": "本地工具桥接",
  "mcp_config": {
    "transport_type": 1,
    "endpoint": "https://<your-https-host>/mcp?token=<mcp.token>"
  }
}
```

- **响应**：`{"data":{"connector":{"connector_id":"471206408706","enabled":true}},"code":0}`
- **传输类型（`transport_type`）**：当前网关通过 `POST /mcp` 实现 Streamable HTTP，**请使用 `1`（`STREAMABLE_HTTP`）**；`GET /mcp` 目前仅返回空响应，无法完成传统 `2`（`SSE_HTTP`）握手（`3` 会报 `connector config format illegal`）。本机也可使用 `stdio_config{command, params, env}` 拉起 `scripts/mcp_stdio_bridge.py` 并通过 `MCP_HTTP_TOKEN` 传递令牌。
- **管理端点**：更新用 `.../connector/update_personal`，会话级启停用 `.../skills/connector/set_conversation_enabled`。
- **完整接入配置**：见 [README.md](../README.md#-工具调用与-mcp-接入)。

| 对比维度 | `tool_local` 桥接 | 官方 MCP Connector |
|---|---|---|
| 协议标准 | 豆包私有轮询协议 | 标准 MCP（Streamable HTTP / JSON-RPC 2.0） |
| 维护成本 | 高（易随客户端版本变动） | 低（官方开放接口） |
| 权限与安全 | 复用账号 Cookie + `local.workspace.apply` 路径检查（不解析符号链接） | 默认仅回环 + `mcp.token` 鉴权（`Read`/`Write`/`List` 检查传入路径且不解析符号链接；`Bash` 继承网关进程权限） |
| 适用场景 | 模拟客户端内置 Agent 循环 | 为模型或 IDE 挂载自定义本机/远程工具 |

---

← 返回 [项目首页 README.md](../README.md)
