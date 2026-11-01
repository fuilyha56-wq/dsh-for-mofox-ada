# DSH Adapter 操作参考

所有入口最终调用同一个接口：

```python
await service.execute(operation, parameters)
```

HTTP 使用 `POST /api/dsh-adapter/execute`，LLM Action 使用 `operation` 和
`parameters_json`。未知操作或未知参数会明确失败，不会静默忽略。

## 操作表

| 操作 | 参数 | 说明 |
| --- | --- | --- |
| `status` | 无 | DSH 路径、Web、进程、事件流和操作列表 |
| `session_list` | 无 | 列出 DSH 会话及会话 ID |
| `model_list` | `session_id?` | 查询主机模型目录，或指定会话的当前选择和目录 |
| `model_switch` | `session_id`, `model`, `provider?`, `reasoning_effort?` | 按实时目录校验并切换会话模型 |
| `preset_list` | 无 | 查询 DSH 实时提供的 Agent preset 模式 |
| `preset_switch` | `session_id`, `preset` | 按 ID 或显示名切换指定空白会话模式 |
| `ensure_web` | `start_timeout?` | 探测或启动配置的 Web profile |
| `headless` | `task`, `cwd?`, `environment?`, `timeout?`, `patches?` | 运行一次 headless Agent 任务 |
| `rpc_call` | `method`, `payload?` | 调用任意 `/api/<method>` 一元 RPC |
| `respond` | `rpc_id`, `result` | POST `/api/respond`，回答问题或交互请求 |
| `http_request` | `method`, `path`, `query?`, `headers?`, `json_body?`, `body_base64?` | 请求 DSH 同源任意 HTTP 路径 |
| `cli_run` | `arguments`, `cwd?`, `stdin?`, `environment?`, `timeout?` | 执行任意 DSH CLI 参数并等待退出 |
| `process_start` | `process_id`, `arguments`, `cwd?`, `environment?`, `new_console?` | 启动长期 DSH profile/命令；`new_console=true`（仅 Windows）在独立 PowerShell 窗口运行，关闭 MoFox 仍会回收 |
| `process_write` | `process_id`, `text` | 写入长期进程 stdin |
| `process_output` | `process_id`, `after_sequence?`, `limit?`, `wait_seconds?` | 增量读取 stdout/stderr |
| `process_list` | 无 | 列出长期进程（含 attached/managed_by_runtime 标记） |
| `process_stop` | `process_id` | 停止长期进程（进程树强杀） |
| `process_attach` | `process_id`, `pid`, `manage_lifecycle?` | 接管一个已在运行的 DSH 进程；`manage_lifecycle` 缺省取配置 `bridge.attach_manage_lifecycle`（true=MoFox 关闭随行终止，false=保留） |
| `process_detach` | `process_id` | 解除接管，不终止进程 |
| `event_start` | `stream` | 启动 `mux` 或 `host` HTTP SSE 下行流 |
| `event_stop` | `stream` | 停止事件流 |
| `event_status` | `stream` | 查询事件流状态 |
| `event_read` | `stream`, `after_sequence?`, `limit?`, `wait_seconds?` | 增量读取完整 ServerRequest 信封 |
| `data_list` | `path?`, `recursive?`, `pattern?`, `limit?` | 列出 DSH 数据目录 |
| `data_read` | `path`, `offset?`, `limit?` | 分页读取原始文件，返回 Base64 和可选 UTF-8 文本 |

带 `?` 的参数可省略。`arguments`、`patches` 是字符串数组；`environment`、
`query`、`headers` 是字符串键值对象。

## 会话与模型

先用 `session_list` 取得目标会话 ID，再用 `model_list` 查询 DSH 实际提供的模型：

```json
{
  "operation": "model_list",
  "parameters": {
    "session_id": "SESSION_ID"
  }
}
```

切换模型时可以省略 provider，适配器会在该会话的实时目录中唯一解析，并校验可选
推理等级：

```json
{
  "operation": "model_switch",
  "parameters": {
    "session_id": "SESSION_ID",
    "model": "deepseek-v4-flash",
    "reasoning_effort": "high"
  }
}
```

模型 ID 或显示名均可匹配；真正提交给 `session.selectModel` 的是目录中的规范 ID。
不存在的模型会返回可用的 `provider/model` 列表，不会把 MoFox 模型配置误当作 DSH 目录。

## Agent preset 模式

先用 `session_list` 选择 `blank=true` 的空白会话，再查询实时模式目录：

```json
{
  "operation": "preset_list",
  "parameters": {}
}
```

切换时可传目录 ID，也可传显示名：

```json
{
  "operation": "preset_switch",
  "parameters": {
    "session_id": "SESSION_ID",
    "preset": "PTC 模式"
  }
}
```

当前内置映射为 `standard`/标准模式、`code`/PTC 模式、`minimal`/极简模式、
`cordis`/创造模式。适配器先调用 `agentPreset.list` 解析真实 ID，再调用
`agentPreset.select`。DSH 仅允许空白会话切换；已有对话的会话会返回
`agent-preset-locked`。

## 任意 RPC

`rpc_call` 不维护硬编码方法白名单，因此可承载当前和后续 DSH 一元 RPC。是否支持
某个方法及其 payload schema 由运行中的 DSH 决定。当前安装可见的域包括：

- `session.*`：list、search、create、history、models、selectModel、rename、fork、prompt、attachment、updateQueue、cancel
- `subagent.*`：list、history、prompt、interrupt
- `workspace.*`：list、create、rename、delete、排序、归档
- `host.*`：describe、目录选择/浏览/创建、openPath
- `agentPreset.*`、`goal.*`、`skill.list`
- `settings.*`、`credentials.*`、`llm.*`

示例：

```json
{
  "operation": "rpc_call",
  "parameters": {
    "method": "session.history",
    "payload": {
      "sessionId": "SESSION_ID",
      "maxMessages": 100
    }
  }
}
```

业务失败仍是 HTTP 200，并保留在结果的 `ok: false` 与 `error` 中；传输或协议错误才
由桥抛出异常。

## 任意 CLI 与 Profile

`cli_run` 和 `process_start` 直接将字符串数组交给配置的 DSH 入口，不经过 shell
拼接。由此可使用任意已安装 profile、patch 和 plugin 子命令：

```json
{
  "operation": "cli_run",
  "parameters": {
    "arguments": ["--profile", "web", "--dump-config"]
  }
}
```

```json
{
  "operation": "process_start",
  "parameters": {
    "process_id": "custom-profile",
    "arguments": ["--profile", "custom", "--patch", "E:\\patch.yml"],
    "cwd": "E:\\workspace"
  }
}
```

需要持续运行、持续读取输出或写入 stdin 时使用 `process_*`；单次命令使用
`cli_run`。`process_id` 允许字母、数字、点、下划线和连字符，长度最多 64。

## 事件与交互

Web profile 提供两条只下行 HTTP SSE：`GET /api/events.mux` 与
`GET /api/events.host`。桥为每条消息添加独立递增 `sequence`，但 `message` 内仍是
DSH 原始完整信封。启用原生 Adapter 后，每个 `sessionId` 映射为一条
`platform=dsh` 的 Neo-MoFox 私聊流。

收到需要回答的 ServerRequest 后，取其 `rpcId`，再调用：

```json
{
  "operation": "respond",
  "parameters": {
    "rpc_id": "SERVER_REQUEST_RPC_ID",
    "result": {
      "ok": true,
      "value": {}
    }
  }
}
```

具体 `value` 结构由该 ServerRequest 的方法定义；错误结构同样可通过 `result`
原样发送。

对于 Web session 的 `question/requested` 与 `approval/requested`，LLM 不应调用通用
`respond` operation。应使用受同流校验的 `dsh_respond` Action，或者 Owner `/dsh respond`
命令与以下 Service API。普通 `session.prompt` 在该 session 存在 pending 交互时会被拒绝。

### `dsh_respond` Action

Action 必须在收到对应 DSH 入站事件的同一私聊流中调用：

```json
{
  "rpc_id": "QUESTION_RPC_ID",
  "response_type": "answer",
  "response_json": "[{\"id\":\"language\",\"selected\":[\"Python\"]}]"
}
```

`response_type` 仅支持：

| 值 | `response_json` | 作用 |
| --- | --- | --- |
| `answer` | JSON 对象数组 | 回答 question；每项含 `id`、`selected[]` 和可选 `custom` |
| `cancel` | 可省略 | 取消 pending question |
| `approve` | 可省略 | 请求单次允许，受 `approval_policy` 限制 |
| `reject` | 可省略 | 拒绝 pending approval |

Action 固定以 Bot 身份调用，不能通过参数模拟 Owner。`ask` 策略下只有 Owner 命令能发送
`allowed-once`；`autonomous` 允许 Bot 与 Service 单次批准；`reject` 会由 Adapter 自动拒绝
首次审批请求。只有 `/api/respond` 返回 `{"accepted": true}` 才消费 pending。其它拒绝会保留
为可重试；`reason="not-pending"` 会将该记录标记为 stale。

### Service 交互接口

```python
async def list_pending(session_id: str | None = None) -> list[dict[str, Any]]: ...
async def answer_question(rpc_id: str, answers: list[dict[str, Any]]) -> dict[str, Any]: ...
async def cancel_question(rpc_id: str) -> dict[str, Any]: ...
async def respond_approval(rpc_id: str, outcome: str) -> dict[str, Any]: ...
```

`list_pending()` 返回 `rpc_id`、`session_id`、`kind`、`state`、`approval_id`，不返回题面或
凭据。Service 的 actor 始终为 `service`，调用者不能伪造 Owner；因此 `ask` 策略下只能拒绝。

## HTTP 下载与非 RPC 接口

当 MoFox `[mutual_control].enabled = true` 时，DSH 侧的 `mofox_send` 工具可调用：

```json
POST /api/dsh-adapter/send
{
  "platform": "qq",
  "user_id": "123456",
  "text": "由 DSH 通过 Neo-MoFox 发送"
}
```

私聊用 `user_id`，群聊用 `group_id`，两者必须且只能提供一个。该接口使用
MoFox `stream_api.get_or_create_stream` 和 `send_api.send_text`，可选 `reply_to`。
若设置 `router.shared_token`，DSH 工具的 `sharedToken` 必须配置相同值。

`http_request` 覆盖不属于一元 RPC 的 DSH 路径，例如会话日志导出：

```json
{
  "operation": "http_request",
  "parameters": {
    "method": "GET",
    "path": "/api/session.export",
    "query": {
      "sessionId": "SESSION_ID",
      "includeDescendants": "true"
    }
  }
}
```

二进制响应始终返回 `body_base64`。文本或 JSON 响应还会返回 `text`。
