<div align="center">

# doubao2api

**将豆包客户端「工作模式」的 `/chat/completion` 协议封装为 OpenAI & Anthropic 兼容网关**  
内置多账号号池、密钥分发、额度监控、每日自动签到、现代化管理面板与安全 MCP Server

[![CI](https://github.com/yyydsz/doubao2api/actions/workflows/ci.yml/badge.svg)](https://github.com/yyydsz/doubao2api/actions/workflows/ci.yml)
![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)
![Zero Go Deps](https://img.shields.io/badge/Go%20依赖-零第三方依赖-10b981)
![Panel](https://img.shields.io/badge/面板-FastAPI%20%2B%20单页静态前端-009688?logo=fastapi&logoColor=white)
![MCP](https://img.shields.io/badge/MCP-内置%20JSON--RPC%202.0-6366f1)
![License](https://img.shields.io/badge/License-MIT-blue)

[核心特性](#-核心特性) · [架构总览](#-架构总览) · [快速开始](#-快速开始) · [接口文档](#-接口文档) · [模型清单](#-工作模式可用模型) · [工具调用与 MCP](#-工具调用与-mcp-接入) · [协议要点](#-协议要点实测) · [常见问题](#-常见问题)

</div>

---

## ✨ 核心特性

### 网关（单二进制 Go，零第三方依赖）
- **OpenAI 兼容接口**：`/v1/chat/completions`（流式 + 非流式，完整输出首帧 `role: assistant`、`model`、`system_fingerprint` 及 `stream_options.include_usage` 估算用量尾包）、`/v1/models` 与 `/v1/models/{id}`（含 `context_length` / `max_tokens`，自动过滤 `enabled: false`）。
- **Anthropic Messages 兼容**：`/v1/messages`（流式 + 非流式 + `thinking` 块 + `max_tokens` 输出上限 + `x-api-key` 鉴权 + 上游断流/提前 EOF 流内返回 `event: error`；**目前仅支持文本与思考对话，`stop_reason` 为 `end_turn` 或 `max_tokens`，暂不支持 `tool_use`**）。
- **模型后缀与思考强度开关**：支持 `reasoning_effort`（`none` / `low` / `medium` / `high` / `max`）及免配置模型后缀（`-think` 输出 `<think>` 标签、`-nothink` 关闭思考、`-low` / `-medium` / `-high` / `-max`）。
- **10 个工作模式模型可切**：覆盖豆包 2.1、DeepSeek V4、Kimi K3/K3.1、GLM 5.3，按模型自动下发对应 `memory_profile` 与上下文窗口（256k / 300k）。
- **思考过程与正文分离**：`CHUNK_DELTA.text` → `delta.content`，`block_type=10040` → `delta.reasoning_content`，`SSE_REPLY_END.brief` 兜底。
- **多轮会话复用**：自动从 `SSE_ACK` 提取 `conversation_id` / `section_id` 维持上下文，首轮支持压平历史消息。
- **智能号池调度**：Cookie 账号池、会话粘性（Sticky TTL）、限流/过载自动冷却、鉴权失败自动停用、大请求滑动窗口预算，重启自动加载 `accounts.json`。
- **多密钥分发与统计**：`/v1/*` 强制校验 API Key（支持 `Authorization: Bearer` / `x-api-key`），按密钥统计 7 日与当日估算用量。
- **跨域与容器化**：`/v1/*` 默认支持 CORS 预检（可配 `cors.allow_origins`），内置多阶段 `Dockerfile`、`docker-compose.yml` 与 Windows x64 预编译包发布。
- **每日自动签到 & 额度查询**：定时调用豆包签到接口领额度并落盘，实时汇总账号剩余额度；上游静默超阈值自动下发 SSE `: ping` 心跳保活。
- **内置 MCP Server**：暴露 `/mcp`（Streamable HTTP / JSON-RPC 2.0），默认仅限回环访问，支持 `mcp.token` / `DOUBAO2API_MCP_TOKEN` 鉴权；`Read`/`Write`/`List` 会检查传入路径是否超出 `work_mode.workspace`（不解析符号链接），`Bash` 具备执行超时控制。

### 现代管理面板（FastAPI + 零构建单页前端，8 个页签）
支持**深色 / 浅色一键切换**与**移动端抽屉导航**，无需安装 Node.js 即可运行：

| 页签 | 核心能力 |
|---|---|
| **概览** | 网关在线状态、号池健康度、剩余额度及分组明细、今日消耗、请求数与平均延迟 |
| **账号管理** | **手动导入 Cookie**（自动清理 `Cookie:` 前缀）、一键热更新 Cookie、搜索筛选、启停与删除 |
| **号池与签到** | 实时查看号池状态（在线 / 冷却 / 停用、失败次数）+ **每日签到记录** + 全部/单号立即签到 |
| **密钥与用量** | 签发 / 显隐 / 复制 / 删除密钥，**分密钥 Token 用量统计**（近 1/7/30 天 + 今日） |
| **模型清单** | 展示模型名、显示名、豆包 key、`item_id`、上下文、倍率与默认标记，支持**逐模型 / 全部连通性测试** |
| **请求日志** | 本地时区记录、状态筛选、关键字搜索与完整报错详情弹窗 |
| **对话测试台** | 模型与思考强度切换、流式逐字渲染、**可折叠思考过程**、安全 Markdown / 代码块复制、中断生成 |
| **设置与接入** | 只读运行配置总览，内置 Python SDK / Anthropic / cURL 一键复制接入代码 |

---

## 🏗 架构总览

```mermaid
flowchart LR
    Client["OpenAI / Anthropic 客户端 · Cherry Studio · DSH"] -->|POST /v1/chat/completions & /v1/messages| GW["doubao2api Go 网关 (:8850)"]
    Panel["FastAPI 管理面板 (:8860)"] -->|/admin/* 回环或 Admin Token| GW
    Panel -.->|写入 & 热加载| AccFile["accounts.json"]
    AccFile -.-> GW
    GW -->|POST /chat/completion| Doubao["豆包工作模式 (agent_mode=1)"]
    IDE["IDE / 豆包个人 Connector"] -.->|/mcp (回环或 mcp.token 鉴权)| MCP["内置 MCP Server (Bash / Read / Write / List)"]
    MCP --- GW
```

---

## 🚀 快速开始

### 方式一：Windows x64 预编译版

从 [GitHub Releases](https://github.com/yyydsz/doubao2api/releases) 下载 `doubao2api-windows-amd64.zip` 并解压到独立目录。同一 Release 提供 `.sha256` 校验文件，可用 PowerShell 的 `Get-FileHash` 核对。

```powershell
Copy-Item config.example.json config.json
# 编辑 config.json，配置豆包账号及自定义 api_keys（或留空后在面板生成）
.\doubao2api.exe -config config.json
```

> [!NOTE]
> 预编译包包含网关与示例配置；需要管理面板时，按下方「启动管理面板」步骤安装 Python 依赖即可。维护者推送 `v` 开头的数字版本标签（例如 `v0.1.0`）时，GitHub Actions 会自动构建、验证并发布 Windows x64 安装包。

### 方式二：源码编译与手动部署

#### 1. 编译网关（Go 1.22+，零第三方依赖）

```bash
git clone https://github.com/yyydsz/doubao2api.git
cd doubao2api
go build -trimpath -o doubao2api ./cmd/server
```

#### 2. 准备配置

```bash
cp config.example.json config.json
```

最少填写 `accounts[].cookie`；也可以留空，启动后在管理面板「**账号管理**」页粘贴 Cookie 导入。

<details>
<summary>点击展开 <code>config.json</code> 核心配置示例</summary>

```jsonc
{
  "listen": "0.0.0.0:8850",
  "api_keys": [],                         // 留空：面板「密钥与用量」页生成并写入 keys.json
  "reasoning_mode": "reasoning_content",  // 可选 "think_tag" 输出 <think>...</think>
  "cors": {
    "enabled": true,
    "allow_origins": ["*"]
  },
  "upstream": {
    "chat_url": "https://www.doubao.com/chat/completion",
    "heartbeat_seconds": 15,
    "flatten_history": true,
    "query": {
      "pc_version": "2.32.6",             // 活动与模型按客户端版本放行
      "runtime_version": "3.42.0"
    }
  },
  "accounts": [],                         // 留空：启动后由面板写入 accounts.json
  "default_model": "deepseek-v4-flash",
  "models": [
    "auto", "doubao-2.1-lite", "doubao-2.1-pro",
    "deepseek-v4-flash", "deepseek-v4-pro",
    "kimi-k3", "kimi-k3.1-pro", "kimi-k3.1-pro-fast",
    "glm-5.3", "glm-5.3-flash"
  ],
  "model_aliases": {
    "deepseek-v4-flash": "person-deepseek-v4-1-flash-261017",
    "kimi-k3.1-pro": "person-kimi-k3-1-pro-261111"
    // 完整映射见 config.example.json
  },
  "model_params": {
    "deepseek-v4-flash": {
      "display": "DeepSeek V4.1 Flash", "item_id": "10001", "ratio": "限时 0.01x",
      "memory_profile": "300k_230", "total_window_size": "300000"
    },
    "doubao-2.1-pro": {
      "display": "豆包 2.1 Pro", "item_id": "5", "ratio": "0.65x",
      "memory_profile": "256k", "total_window_size": "256000"
    }
  },
  "work_mode": {
    "enabled": true,
    "bot_id": "7338286299411103781",
    "mode_id": "3",
    "reasoning_effort": "4",
    "workspace": ""                       // Read/Write/List 与 agent_bridge 根目录；Bash 仅以此为起始工作目录
  },
  "mcp": {
    "token": "",                          // 留空则仅回环可访问；也可设环境变量 DOUBAO2API_MCP_TOKEN
    "allow_public": false,                // 非隔离内网禁止设为 true
    "exec_timeout_seconds": 30
  },
  "checkin": {
    "enabled": true,
    "hour": 9,
    "scene": "pc_incentive_task_mvp_v3"
  }
}
```

</details>

#### 3. 启动网关

```bash
./doubao2api -config config.json
```

#### 4. 启动管理面板（Python 3.10+）

```bash
cd manager
python3 -m venv venv
./venv/bin/pip install fastapi "uvicorn[standard]"

GW_BASE=http://127.0.0.1:8850 PANEL_AUTH=admin:yourpass \
  ./venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8860
```

> [!TIP]
> 面板与网关同机部署时，仅需配置 `GW_BASE`（无需手动设置 `GW_KEY`），测试台会自动复用现有密钥或创建 `panel` 服务密钥。  
> 打开 `http://127.0.0.1:8860` → 「**账号管理**」导入 Cookie → 「**密钥与用量**」生成客户端 Key → 「**对话测试台**」直接体验。

### 方式三：Docker Compose 一键部署（可选）

首次启动前先准备数据目录与强管理凭据（网关与面板默认仅绑定宿主机 `127.0.0.1`，且必须显式设置 `DOUBAO2API_ADMIN_TOKEN` 和 `PANEL_AUTH`；若 `./data/config.json` 尚不存在，容器首次启动会自动初始化默认配置并**清空 `api_keys`**，避免暴露固定示例密钥）：

```bash
mkdir -p data
export DOUBAO2API_ADMIN_TOKEN="$(openssl rand -hex 24)"
export PANEL_AUTH="admin:your-strong-password"
docker compose up -d --build
```

启动后请先打开管理面板（`http://127.0.0.1:8860`）在「**密钥与用量**」页生成业务密钥，再调用 `/v1/*` 接口（如手动复制 `config.example.json`，也请先清空或替换其中的示例 `api_keys`）。

> [!IMPORTANT]
> 如需将网关监听暴露到宿主机非回环网卡，请先在面板创建业务密钥后再设置 `GATEWAY_BIND=0.0.0.0`（管理面板建议保持 `127.0.0.1` 并通过 SSH 隧道或反向代理访问）。

### 客户端接入示例

```bash
export OPENAI_BASE_URL=http://127.0.0.1:8850/v1
export OPENAI_API_KEY=sk-xxxxxxxx        # 在面板「密钥与用量」页生成
```

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8850/v1",
    api_key="sk-xxxxxxxx",
)
resp = client.chat.completions.create(
    model="kimi-k3.1-pro",
    messages=[{"role": "user", "content": "你好，介绍一下你自己"}],
)
print(resp.choices[0].message.content)
```

---

## 📡 接口文档

### 业务与健康检查接口

| 方法 | 路径 | 鉴权 | 说明 |
|---|---|---|---|
| `POST` | `/v1/chat/completions` | API Key | OpenAI 兼容对话（流式 / 非流式 / `include_usage`） |
| `POST` | `/v1/messages` | API Key / `x-api-key` | Anthropic Messages 兼容对话（流式 / 非流式 / `thinking` / `max_tokens`，仅文本对话暂不含 `tool_use`） |
| `GET` | `/v1/models` | API Key | 模型清单（含 `context_length` / `max_tokens`，过滤停用模型） |
| `GET` | `/v1/models/{id}` | API Key | 单模型详情 |
| `GET` | `/status` | API Key | 号池状态概览 |
| `GET` | `/healthz` | 无 | 网关健康检查与运行时长 |

### 管理接口（`/admin/*`）

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/admin/status` | 号池实时健康状态 |
| `GET` | `/admin/models` | 模型管理元数据（`model_item_key` / `item_id` / 窗口 / 倍率） |
| `GET` | `/admin/accounts` | 号池账号列表（不下发 Cookie） |
| `POST` | `/admin/reload` | 从 `accounts.json` 热加载账号 |
| `POST` | `/admin/cookie` | 单账号 Cookie 热更新 |
| `POST` | `/admin/accounts/enable` | 手动恢复停用账号 |
| `DELETE` | `/admin/accounts?name=` | 将指定账号移出号池 |
| `GET` | `/admin/quota` | 查询账号剩余额度与分组明细 |
| `GET` / `POST` / `DELETE` | `/admin/keys` | 密钥列表 / 创建 / 删除 |
| `GET` | `/admin/usage?days=7` | 按密钥聚合近 N 天与当日用量 |
| `POST` / `GET` | `/admin/checkin` | 立即触发签到 / 查询最近签到状态 |
| `POST` / `GET` | `/admin/accounts/qr` | 扫码会话接口（受上游风控限制，面板已隐藏） |

### 内置 MCP 接口

| 方法 | 路径 | 访问控制 | 说明 |
|---|---|---|---|
| `POST` | `/mcp` | 默认仅回环；配置 `mcp.token` 后强制令牌鉴权 | Streamable HTTP / JSON-RPC 2.0 MCP Server（`GET /mcp` 仅返回空占位响应，不支持传统 SSE 握手） |

> [!NOTE]
> - `/admin/*` 默认**仅允许回环地址（`127.0.0.1` / `::1`）访问**；跨主机管理需显式配置 `admin_token` 或环境变量 `DOUBAO2API_ADMIN_TOKEN`。
> - `/v1/*` 必须携带有效密钥；未创建任何密钥时会返回明确的 `no_keys` 提示（不会放行）。
> - 若误将面板端口（`8860`）当网关端口调用 `/v1/*`，面板会返回明确指引提示改用网关端口（`8850`）。

---

## 🤖 工作模式可用模型

豆包工作模式参数：`agent_mode=1`、`mode_id=3`（工作任务）。以下 10 个模型均已逐个实测：

| 对外模型名 | 豆包 `model_item_key` | `item_id` | 上下文窗口 | `memory_profile` | 价格倍率 | 实测状态 |
|---|---|---:|---:|---|---|---|
| `auto` | `9` | `9` | 256,000 | `256k` | 免费 | ✅ 可用 |
| `doubao-2.1-lite` | `seed-lite-7b` | `10001` | 256,000 | `256k` | 限时 0.01x | ✅ 可用 |
| `doubao-2.1-pro` | `5` | `5` | 256,000 | `256k` | 0.65x | ✅ 可用 |
| `deepseek-v4-flash` | `person-deepseek-v4-1-flash-261017` | `10001` | 300,000 | `300k_230` | 限时 0.01x | ✅ 默认 |
| `deepseek-v4-pro` | `person-deepseek-v4-pro-ga-260813` | `10001` | 300,000 | `300k_230` | 0.46x | ✅ 可用 |
| `kimi-k3` | `person-kimi-k3-261111` | `10001` | 300,000 | `300k_230` | 1.48x | ✅ 可用 |
| `kimi-k3.1-pro` | `person-kimi-k3-1-pro-261111` | `10001` | 300,000 | `300k_230` | 0.95x | ✅ 可用 |
| `kimi-k3.1-pro-fast` | `person-kimi-k3-1-pro-highspeed-261111` | `10001` | 300,000 | `300k_230` | 1.44x | ✅ 可用 |
| `glm-5.3` | `person-glm-5-3-261111` | `10001` | 300,000 | `300k_230` | 0.80x | ⚠️ 上游报错 |
| `glm-5.3-flash` | `person-glm-5-3-flash-261111` | `10001` | 300,000 | `300k_230` | 0.08x | ⚠️ 上游报错 |

- **兼容别名**：`doubao`、`deepseek` → `person-deepseek-v4-1-flash-261017`。
- **窗口说明**：300k 为当前档位上限（豆包 2.1 系列仅 256k）；模型清单源自客户端缓存 `_DesktopActionBarBriefListRequestCacheDataV1`（`modeSelectData.menuConfV2.mode_list`），上游调整时同步更新 `model_aliases` 即可。

> [!WARNING]
> `glm-5.3` 与 `glm-5.3-flash` 目前上游返回「出了点问题，请稍后重试。」，疑似账号档位尚未开通。

---

## 🔌 工具调用与 MCP 接入

豆包工作模式本质上是「云端规划 + 本地执行」的 Agent：服务端下发 `cmd_call`，客户端执行后回传。第三方客户端要获得真实工具调用能力，有两条路线。完整抓包实证见 [docs/AGENT-PROTOCOL.md](docs/AGENT-PROTOCOL.md)。

### 路线 A：内置 MCP Server（推荐，工具真实执行）

网关在 `internal/server/mcp.go` 内置 Streamable HTTP（JSON-RPC 2.0）MCP Server（端点：`POST /mcp`），支持 `initialize`、`notifications/initialized`、`ping`、`tools/list`、`tools/call`：

| 内置工具 | 说明 | 边界与权限说明 |
|---|---|---|
| `Bash` | 执行本机 Shell 命令（Windows 走 PowerShell，Linux/macOS 走 `/bin/sh`） | **仅将 `work_mode.workspace` 设为 Shell 起始工作目录（不提供文件系统隔离）**，命令仍继承网关进程完整的文件与系统访问权限；受 `mcp.exec_timeout_seconds`（默认 30s）超时限制 |
| `Read` | 读取工作区内文件，返回带行号文本 | 检查传入路径是否超出 `work_mode.workspace`（防 `../` 越界），**此检查不解析符号链接** |
| `Write` | 覆盖或新建工作区内文件 | 同上 |
| `List` | 列出工作区内目录内容 | 同上 |

#### 1. 访问控制与鉴权配置

> [!IMPORTANT]
> `/mcp` 具备本地命令执行与文件读写能力，部署前请注意以下访问控制与权限边界（见 `internal/server/mcp.go`）：
> - **默认策略**：未配置令牌时**仅允许本机回环地址（`127.0.0.1` / `::1`）访问**，来自非回环地址的请求会直接返回 `403`（JSON-RPC 错误码 `-32001`）。
> - **令牌鉴权（跨主机 / 生产推荐）**：在 `config.json` 中设置 `mcp.token` 或通过环境变量 `DOUBAO2API_MCP_TOKEN` 配置强随机令牌。**一旦配置令牌，本机与远程客户端均必须提供相同令牌**，支持以下三种传参方式（后端使用常量时间比对）：
>   - 请求头 `Authorization: Bearer <token>`（推荐）
>   - 请求头 `x-api-key: <token>`
>   - 查询参数 `?token=<token>`（适用于不支持自定义请求头的客户端，建议配合 HTTPS 使用）
> - **权限隔离边界**：`Read` / `Write` / `List` 仅检查传入路径是否超出 `work_mode.workspace`（此检查不解析符号链接）；`Bash` 仅以该目录作为初始工作目录（`cmd.Dir`），**不构成文件系统隔离**，如需限制访问范围请以低权限用户或在容器/虚拟机中运行网关。
> - **跨主机安全传输**：两端不在同一主机时，请使用受信任的 HTTPS 反向代理并启用 `mcp.token`，或通过 SSH 隧道转发至网关回环地址。
> - **`mcp.allow_public`**：仅在完全隔离的受信任内网按需设为 `true`；**严禁在公网环境开启**。

#### 2. 在 IDE / MCP 客户端接入（DSH、Claude Desktop、Cursor 等）

在客户端的 MCP 配置中添加以下内容（注意 `/mcp` 与模型使用的 `/v1` 是两个不同地址）。连接后先刷新工具列表，再用 `List` 列出配置的工作目录验证链路可用：

```jsonc
// 方式 1：stdio 桥接（客户端仅支持命令行启动时使用，脚本位于 scripts/mcp_stdio_bridge.py）
// 可选环境变量：MCP_HTTP_URL（默认 http://127.0.0.1:8850/mcp）、MCP_HTTP_TOKEN（与 mcp.token 一致）
{
  "mcpServers": {
    "doubao-bridge": {
      "command": "python",
      "args": ["<仓库路径>/scripts/mcp_stdio_bridge.py"],
      "env": {
        "MCP_HTTP_TOKEN": "<已配置的 mcp.token，未配置令牌时删除 env>"
      }
    }
  }
}

// 方式 2：HTTP 直连（本机回环未设令牌时可省略 headers；已设 mcp.token 或远程访问时必须携带令牌）
{
  "mcpServers": {
    "doubao-bridge": {
      "url": "http://127.0.0.1:8850/mcp",
      "headers": {
        "Authorization": "Bearer <已配置的 mcp.token>"
      }
    }
  }
}
```

#### 3. 注册为豆包官方「个人 Connector」

客户端逆向与实测证实，豆包支持通过**个人 Connector** 直接接入外部 MCP 服务。**远程接入前，请务必先在网关配置 `mcp.token` / `DOUBAO2API_MCP_TOKEN`（否则默认回环策略会拒绝远程请求），并确认使用 HTTPS 且 Connector 能传递该令牌**：

```http
POST https://www.doubao.com/alice/office/skills/manage/connector/create_personal
Content-Type: application/json

{
  "name": "my-bridge",
  "description": "本地工具桥接",
  "mcp_config": {
    "transport_type": 1,
    "endpoint": "https://<your-https-host>/mcp?token=<mcp.token>"
  }
}
```

- **返回示例**：`{"data":{"connector":{"connector_id":"471206408706","enabled":true}},"code":0}`。
- **`transport_type` 取值**：当前网关通过 `POST /mcp` 实现 Streamable HTTP，**请使用 `1`（`STREAMABLE_HTTP`）**；`GET /mcp` 目前仅返回空响应，无法完成传统 `2`（`SSE_HTTP`）握手（传 `3` 会报 `connector config format illegal`）。若由客户端本地拉起进程，也可使用 `stdio_config{command, params, env}` 并通过 `MCP_HTTP_TOKEN` 传递令牌。
- **如果 Connector 支持自定义请求头**：优先使用 `Authorization: Bearer <mcp.token>` 替代 URL 查询参数中的 `?token=`。
- **管理接口**：更新配置使用 `.../connector/update_personal`，会话级启停使用 `.../skills/connector/set_conversation_enabled`。

### 路线 B：`agent_bridge`（将 `cmd_call` 桥接为 OpenAI `tool_calls`）

默认开启（可在 `config.json` 中设 `"agent_bridge": {"enabled": false}` 关闭）。执行链路：

```text
chat/completion → msg/ack 拉取 cmd_call（含重试）→ 工作区内执行 → upload_tool_call_result → msg/complete
```

- **已打通**：`msg/ack` 窗口轮询与失败重试、`local.workspace.apply` 校验传入路径后在 `work_mode.workspace` 内落盘并回传（此检查不解析符号链接）。
- **未完成**：`Bash` / `Read` 等 IDE 工具尚未被模型自动选中（工具声明需挂在自有 Connector 下）。

> [!CAUTION]
> **注意：工作模式的「本地文件」实际是云端沙箱**  
> 实测让模型「在桌面新建 hello.txt」时，模型操作并描述的是**豆包沙箱内的影子文件**，并不会真实写入你的宿主机桌面。需要操作宿主机真实文件时，请务必使用**路线 A（MCP）**。

---

## 🍪 导入豆包账号（Cookie）

豆包客户端或网页版登录后，抓包复制请求头中的 `Cookie` 即为完整登录态（需包含 `sessionid`、`sid_tt` 等字段）：

- **方式一（推荐）**：打开管理面板 → 「**账号管理**」→ 粘贴 Cookie（自动剔除 `Cookie:` 前缀）并保存，立即热加载入池。
- **方式二（命令行 / systemd）**：写入 `accounts.json` 并重启网关（启动时自动加载）：

```bash
cat > /opt/doubao2api/accounts.json <<'EOF'
{
  "accounts": [
    {
      "name": "main",
      "cookie": "sessionid=...; sid_tt=...; ttwid=...; s_v_web_id=...; odin_tt=...; passport_csrf_token=...",
      "device_id": "<设备ID>",
      "web_id": "<web_id>",
      "local_app_id": "582478"
    }
  ]
}
EOF
sudo systemctl restart doubao2api
```

---

## 🔬 协议要点（实测）

<details>
<summary>点击展开：工作模式字段、SSE 事件顺序、额度查询与每日签到协议</summary>

### 工作模式关键字段

| 字段 | 值 |
|---|---|
| `option.agent_mode` | `1` |
| `option.conversation_mode` | `2` |
| `option.mode_id` | `"3"` |
| `option.model_config.model_item_key` / `aggregate_params.model_item_key` / `conversation_init_ext.model_item_key` | 三处需保持一致 |
| `option.sse_recv_event_options.support_chunk_delta` | `true`（开启 `CHUNK_DELTA`） |
| `option.conversation_init_ext.reasoning_effort` | `"0"`–`"4"` |

### 响应 SSE 事件顺序

```text
SSE_HEARTBEAT     {}                                  心跳
SSE_ACK           conversation_id / section_id        建会话回执
FULL_MSG_NOTIFY   用户消息入库回执
STREAM_MSG_NOTIFY 首帧壳（agent_id / model_id）
STREAM_CHUNK      patch_op[]（10000 正文 / 10040 思考 / 111 tts）
CHUNK_DELTA       {"text": "..."}                     正文增量（优先）
SSE_REPLY_END     end_type=1 时 msg_finish_attr.brief 完整答案（兜底）
```

### 额度查询

```text
POST https://www.doubao.com/alice/commerce/sale/subscription/quota/summary/
→ data.*.window_limits[].{total_amount, used_amount, used_percent}
```

> 注意：`total_amount` 是**带千分位的字符串**（如 `"1,000"`），解析前需剔除逗号。

### 每日签到

```text
POST https://www.doubao.com/alice/ug/campaign/landing/checkin
body: {"scene": "pc_incentive_task_mvp_v3"}
→ {"data":{"checked_in":true,"continuous_days":2,"idempotent":false,
           "reward_amount":200,"reward_code":"quota_grant"}}
```

- `biz_params` 若携带必须是**对象**，传字符串会返回 400。
- 活动按客户端版本放行，`pc_version` 需与当前客户端一致（实测 `2.32.6` / `runtime 3.42.0`）。
- `idempotent: true` 表示当天已签，奖励不会重复发放。

</details>

---

## ⚠️ 已知限制

1. **扫码登录不可用（已从面板移除）**：即便使用与官网完全一致的参数（`aid=497858` / `device_platform=web` / 短链 / `_lq` 后缀），甚至用真实 Chrome 官网弹窗取码、大陆直连轮询，手机端确认仍报「登录失败，请重新扫码」或「服务繁忙」。结论为豆包服务端拒绝非官方客户端上下文的扫码确认，属上游风控限制。**请直接使用「手动导入 Cookie」**。
2. **Token 用量为估算值**：豆包 SSE 不返回 usage，按输出字符 ÷ 1.7 折算。
3. **Headless 环境**：工作模式会触发本机 sandbox，无桌面/服务器部署需设置 `work_mode.enable_sandbox=false`。
4. **多模态限制**：当前仅支持文本消息，图片/附件上传尚未实现。
5. **模型可用性**：GLM 5.3 两个模型暂不可用（上游返回错误话术）。
6. **免责声明**：本项目仅用于协议学习与技术研究，账号与额度风险自负。

---

## ❓ 常见问题

### Q1：测试台或客户端返回 `401` 怎么排查？

根据网关返回的 `error.code` 对号入座：

| `error.code` | 含义 | 处理方式 |
|---|---|---|
| `no_keys` | 网关中尚未创建任何密钥 | 前往面板「密钥与用量」页生成密钥（新版面板测试台会自动创建 `panel` 密钥） |
| `invalid_api_key` | 密钥不存在、被删除或被停用 | 检查客户端填写的 Key 是否与面板列表一致且已启用 |
| `permission_error` | 非回环地址访问了 `/admin/*` | 管理接口仅限本机访问，或配置 `DOUBAO2API_ADMIN_TOKEN` |

> [!NOTE]
> Cookie 失效**不会**表现为上述下游 `401`，而是上游错误（`upstream_error` / `empty_response`），重新抓包更新 Cookie 即可。

### Q2：支持 Function Calling / `tool_calls`（接入 Cline、Roo Code 等 IDE）吗？

**纯 OpenAI / Anthropic 对话入口暂不支持原生 `tool_calls` / `tool_use`，目前仅支持文本与思考对话。**

真机实测携带 `tools` + `tool_choice=auto` 时，豆包模型会直接使用其内置能力把答案写在 `content` 里，返回 `finish_reason: "stop"` 而无 `tool_calls` 字段，导致等待工具调用的 IDE 一直处于加载状态。

- 需要调用 IDE 自带工具时，请选择支持原生函数调用的接口，或在客户端通过上文的 **[MCP 配置](#-工具调用与-mcp-接入)** 单独添加网关工具。
- 只想使用本项目的文本与思考能力时，将 IDE 切换到聊天模式即可。

> [!TIP]
> IDE 通常不传 `metadata.conversation_id`，每轮请求会在豆包客户端新建会话（完整 `messages` 会通过 `flatten_history` 转发，上下文不受影响）。如需复用同一豆包会话，请在请求中传入相同的 `metadata.conversation_id`。

---

## 📁 目录结构

```text
doubao2api/
├── cmd/
│   ├── server/                             # 网关启动入口（HTTP 服务与优雅关闭）
│   └── bodydump/                           # 开发调试工具：打印请求体与真实抓包逐字段对比
├── internal/
│   ├── config/                             # 配置加载（账号 / 工作模式 / 模型参数 / CORS / MCP / 号池）
│   ├── doubao/                             # 豆包 /chat/completion 请求体构造与 SSE 解析
│   ├── pool/                               # 号池调度（粘性 / 冷却 / 停用 / 在途均衡 / 大请求预算）
│   └── server/                             # HTTP 层：OpenAI / Anthropic 转换、管理接口、Agent 桥接、MCP Server
├── manager/
│   ├── app/                                # FastAPI 管理面板后端（core.py / main.py）与单页前端（web/index.html）
│   └── app.py                              # 零依赖标准库简易版面板
├── scripts/
│   └── mcp_stdio_bridge.py                 # MCP stdio → HTTP 桥接脚本（支持 MCP_HTTP_TOKEN 鉴权）
├── docs/
│   └── AGENT-PROTOCOL.md                   # 豆包客户端 Agent（tool_local）与 MCP Connector 协议抓包实证
├── .github/workflows/
│   ├── ci.yml                              # GitHub Actions CI（go vet / build / test / 配置校验 / 冒烟测试）
│   └── release-windows.yml                 # Windows x64 预编译包构建与 Release 发布
├── Dockerfile                              # 多阶段构建镜像（自动初始化空 api_keys 默认配置）
├── docker-compose.yml                      # 网关 + 面板 Compose 编排（强制凭据、默认仅绑定回环）
└── config.example.json                     # 示例配置文件
```

---

## 🙏 鸣谢

本项目的设计大量借鉴了以下两个优秀项目，特此致谢：

- **[ithtelab/workbuddy-manager](https://github.com/ithtelab/workbuddy-manager)** —— 号池与管理面板的整体架构、会话粘性与大请求预算的设计、面板的交互形态均参考自该项目。
- **workbuddy2api** —— 上游协议适配层（OpenAI 门面 / SSE 转换 / 错误分级 / 粘性调度）的实现范式源自它，本项目的网关结构与之同构。

没有这两个项目的前期探索，就没有这套「协议逆向 → OpenAI 兼容 → 可运营」的落地路径。

---

## 📄 License

[MIT](LICENSE)
