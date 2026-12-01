# 第一阶段技术可行性

CloudCLI 1.37.11 已具备精确定位和启动原会话的入口。Codex 提供真实账户的只读额度接口。本阶段用合成会话验证了原生 Agent 路由的参数与并发行为。要对任意会话无人值守地做条件续跑，还需解决终止信号覆盖、权限继承和发送幂等性。

## 安装版与官方源码

本机 npm 包、官方最新正式标签均为 1.37.11。另比对了调查当时官方 `main` 的相关入口。#1714 的生命周期 Webhook 已随 1.37.8 发布，#1863 的 Agent API 权限参数、能力表和会话状态接口已随 1.37.11 发布。实际权限表以合并后的源码为准。 [最新正式版](https://github.com/siteboon/claudecodeui/releases/latest) · [1.37.11 与 main](https://github.com/siteboon/claudecodeui/compare/v1.37.11...main) · [#1714](https://github.com/siteboon/claudecodeui/pull/1714) · [#1863](https://github.com/siteboon/claudecodeui/pull/1863)

| 原生能力 | 可使用的契约 | 仍需解决 |
| --- | --- | --- |
| 项目与会话 | 用户认证的 `GET /api/projects`、`GET /api/projects/:projectId/sessions`、`GET /api/providers/sessions/running`。按 app ID 读 `/api/providers/sessions/:id`、`/provider-id`、`/messages`。用详情获取项目真实路径、归档状态和名称。 | 全局发现、分页、重新连接、缺失证据处理。 |
| 模型与权限 | `GET /api/providers/:provider/sessions/:id/active-model` 给当前保存的 model、effort 和 permissionMode。Agent 状态接口返回 app ID、provider ID、provider、processing。 | 当前保存的选择可能已被用户修改。失败轮次的实际沙箱、有效策略、身份及高级运行选项尚无统一快照。 |
| Agent `POST /api/agent` | 传明确 app `sessionId`、`projectPath`、`provider`、`message`、`model`、`effort`、`permissionMode`、`stream: true`。也接受可映射的 provider ID。缺失目标返回 404，provider 不符返回 400，项目不符以错误结束，已有活动前台运行返回 409。路由与 WS 共享运行登记。 | 发送方仍需拒绝空 provider ID、归档、设置变化、后台任务及证据不足。没有上一轮条件和跨重启的请求收据。 |
| 聊天 WebSocket | 用户认证的 `/ws`，`chat.subscribe` 连接已知会话的现有运行并跟踪 `seq`，支持 `chat.send`、`chat.abort`。 | 现有运行缓冲有界、驻留内存。订阅未来的所有运行、断线期间完整事件和跨重启重放均无保证。 |
| 生命周期 Webhook | #1714 的 opt-in channel 发送通用结束事件，包括 app session ID、Provider、事件 ID、时间和结果。可作发现遗漏的提示。 | 缺少失败轮次 ID、用量原因、额度时间及有效运行参数。短重试仍可能丢事件。接收端配置与本阶段生产验证分开。 |
| Scheduled Messages | 用户认证的 `/api/scheduled-messages` 可按 `{sessionId, content, options, scheduledFor}` 定时。 | 定时分发传 `interruptActiveRun: true`，到点可取消活跃回合。数据库先 claim 并记已发送，然后尝试启动。编辑器已有的排队草稿走独立路径。两者均缺少额度复核和恢复协议，不用于本项目自动投递。 |
| Provider Runtime 与插件 | Provider Runtime 负责 Provider 实现，将 Provider 会话与 app 会话绑定。CloudCLI 插件可带独立 Node 后端，通过公开 API 操作。 | Provider 注册表列出 Claude、Codex、Cursor、OpenCode。插件后端无公共钩子可监听全量内部终止事件。内部 `onRunSettled` 也只传 app ID，且位于 CloudCLI 进程内。 |

源码入口 [项目路由](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/projects/projects.routes.ts) · [会话路由](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/provider.routes.ts) · [会话详情](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/services/sessions.service.ts#L808-L839) · [Agent 路由](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/agent/agent.routes.ts#L905-L1165) · [WS](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/websocket/services/chat-websocket.service.ts#L744-L847) · [运行登记](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/websocket/services/chat-run-registry.service.ts) · [Webhook](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/notifications/services/webhook-notifications.service.ts#L608-L635) · [定时分发](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/scheduled-messages/services/scheduled-message-dispatcher.service.ts#L73-L148) · [插件后端](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/plugins/plugin-process.service.ts#L14-L72)

## 中断识别与会话定位

1. 全局发现已存在及新建项目的正在运行会话。按 CloudCLI 实例、已认证用户、app 会话 ID 登记运行，再获取明确的 Provider 会话 ID、项目路径和设置。订阅活跃会话并记录当前运行和最后序列，断线后按可用游标回补。数据来源可用性以版本验收为准。
2. 结合终止状态、错误来源、失败轮次和同账号额度快照。直接 App Server 中，`error.willRetry=true` 属于 Provider 正在重试的过程。确认 `turn/completed` 为 `failed` 且错误属于 `usageLimitExceeded` 才符合确定性额度事件。普通 429 须进一步区分临时限流、账单上限、认证、内部重试和明确窗口耗尽。CloudCLI 的 Codex SDK 路由通常转换为错误文本和 `complete.exitCode=1`，信息量较低。不得从普通对话文本、任意 429 或单独 Webhook 形成可执行续跑。
3. 需要重放时，先用 CloudCLI 的会话详情和历史核对。可选地在证据明确、版本兼容且经过验证后，只读关联相同 Provider ID 的 Codex rollout，限定在失败轮次和相关结构化事件，避免处理对话正文。当前 App Server 额度探针与 CloudCLI 运行是不同进程，探针无法观察另一个进程的实时 turn。刚创建的会话如果 Provider 映射尚未形成，只记待核对状态。
4. 以 Provider 返回的桶和重置时间为依据。全部阻塞桶解除后复查与任务适用的额度，读取结果须新鲜且身份一致。重置时间只用于安排查询。无重置、不明桶归属、短期限流仅有 `Retry-After` 或新鲜度无法判定时，保持待核对或通知人工，避免盲发。CloudCLI 会话 `token-usage` 查询的是上下文消费，账户配额由 Provider 接口提供。 [OpenAI Docs 错误](https://learn.chatgpt.com/docs/app-server#errors) · [OpenAI Docs 额度](https://learn.chatgpt.com/docs/app-server#account-and-rate-limits) · [Codex 事件转换](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/list/codex/codex-runtime.provider.ts#L424-L512)

## 恢复路径与边界

- **已验证的路由行为。** 合成测试加载本机 Express Agent 路由，替换鉴权、会话仓库和 Provider 运行器。确认能力表、两套会话 ID 映射、拒绝不存在或不同 Provider 的会话、拒绝错误目录，以及并发请求返回 409。确认传入的 cwd、app/provider ID、model、effort、permissionMode 到达相应运行边界。真实 Provider 线程恢复、浏览器侧同步、身份与沙箱继承需要后续验收。
- **权限与配置。** 1.37.11 的 Codex Agent 只接受 `acceptEdits` 和 `bypassPermissions`，省略即绕过权限。前者对应 `workspace-write` 与 `approvalPolicy: never`。UI 路径的 Codex `default` 不在 Agent 能力表内，不能换权限补齐。Claude 还支持 `default` 和 `plan`，OpenCode 支持 `default`，Cursor 只接受绕过权限。高级参数、人工交互或有效约束无法复现时暂停。Codex 保存的模型可优先于请求值，省略或无效 effort 会走 SDK 默认值。执行前须核对已保存值、可用目录及原有效参数，避免省略字段导致改变。 [权限表](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/agent/agent.routes.ts#L13-L30) · [模型继承](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/services/provider-models.service.ts#L515-L610) · [Codex 运行时](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/list/codex/codex-runtime.provider.ts#L236-L348)
- **精确恢复。** 只提供已有项目路径和明确 app ID，经同一映射恢复 Provider 线程。目标的真实路径、Provider ID、有效设置、当前运行状态和最后一轮都须匹配。Codex 映射为空会进入新线程路径，因此是绝对拒绝条件。WS `chat.send` 值得在隔离环境验证保留 UI 语义，但同样缺少持久收据和上一轮条件。 [Agent 参数与启动](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/agent/agent.routes.ts#L905-L1165) · [WS 发送](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/websocket/services/chat-websocket.service.ts)
- **并发与重复。** 409 防止同时启动同一个会话的两个前台运行。一个人工回合若在预检与 POST 之间开始并完成，现有 API 仍可能接受新请求。请求丢失、处理后断开和处理完毕都可能在查询时显示 `processing:false`。SSE `done` 表示传输结束，`stream:false` 的 `success` 也不保证任务成功。严格保证需服务端原子接纳条件和持久收据。当前版本只适用于观察或有人在场的受控验收。 [状态查询与启动](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/agent/agent.routes.ts) · [响应收尾](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/agent/agent.routes.ts#L1357-L1438)

## Provider 可行性

状态描述当前 VPS 与 CloudCLI 路径。独立 CLI 或官方文档中的能力是适配证据。

| Provider | 本阶段状态 | 额度、终止与会话路径 |
| --- | --- | --- |
| OpenAI Codex / ChatGPT | **已验证**账户 5 小时和周窗口只读获取。**待验证**真实失败回合和 CloudCLI 端到端恢复。 | App Server 的 `account/rateLimits/read` 提供 `primary`、`secondary` 和可选 `rateLimitsByLimitId`。时间以 `resetsAt` Unix 秒为准。官方 `thread/resume` 用精确 ID。生产恢复仍使用 CloudCLI，以保留 UI 可见性和运行约束。API key 类配额与 ChatGPT 订阅桶分别处理。 [OpenAI Docs](https://learn.chatgpt.com/docs/app-server#account-and-rate-limits) |
| Anthropic Claude Code | **待验证**当前 SDK 的原生事件传递、登录与同账号主动额度确认。 | SDK 有 `rate_limit_event` 和可选 `resetsAt`，`StopFailure` 有 `rate_limit` 与会话信息，CLI 可按 `--resume <id>`。官方状态栏在支持的订阅模式及响应后可读 `five_hour`/ `seven_day`。字段可能缺失。应实测 CloudCLI 是否传递所需事件及如何取得新鲜读数，按 Anthropic 规定保留原生登录。 [SDK](https://code.claude.com/docs/en/agent-sdk/typescript#sdkratelimitevent) · [Hook](https://code.claude.com/docs/en/hooks#stopfailure) · [状态栏](https://code.claude.com/docs/en/statusline#rate-limit-usage) · [凭据条款](https://code.claude.com/docs/en/legal-and-compliance#authentication-and-credential-use) |
| Google Antigravity CLI | **当前 CloudCLI 不支持**，独立 CLI 后续可验证。 | `agy --conversation <id>`、`conversations list` 和 ACP 提供精确会话能力。交互状态栏有按桶的剩余额度和 reset，交互 `/usage` 可刷新，headless `/usage` 是文本。新版 headless `AGY_ERROR` 有状态与可重试性，重置仍以已验证的额度源为准。 [会话](https://antigravity.google/docs/cli/conversations/) · [Headless](https://antigravity.google/docs/cli/headless/) · [状态栏](https://antigravity.google/docs/cli/statusline/) · [额度检查](https://antigravity.google/docs/cli/commands/usage/) · [版本记录](https://antigravity.google/docs/changelog) |
| Gemini CLI | **当前 CloudCLI 不支持**，独立 CLI 的剩余可用认证方案待验证。 | `gemini --resume <完整 UUID>`，headless JSON 可提供 session ID 及错误结构。Code Assist 内部 `retrieveUserQuota` 有模型桶和 `resetTime`，公开 headless 契约未承诺此字段。消费者 Google 登录已于 2026-06-18 退役。企业过渡与 API key 需各自验证。 [会话](https://geminicli.com/docs/cli/session-management/) · [Headless](https://geminicli.com/docs/cli/headless/) · [源码额度类型](https://github.com/google-gemini/gemini-cli/blob/main/packages/core/src/code_assist/types.ts#L250-L265) · [消费者退役](https://developers.google.com/gemini-code-assist/docs/deprecations/code-assist-individuals) |
| OpenCode | **待验证** CLI、已登录后端和 CloudCLI 映射。 | 原生 CLI `--session <id>`、ACP `session/load` 与 `session/resume` 支持精确会话。Go 官方用量接口可读滚动、周和月窗口及 reset，适用范围只涵盖对应的 Go 账户。其他后端要做独立适配。OpenCode 重试事件里的 `nextRetryAt` 是软件计划的重试时间。 [CLI](https://opencode.ai/docs/cli/commands/#run) · [ACP](https://opencode.ai/docs/cli/acp/#sessions) · [Go 额度](https://opencode.ai/docs/console/go/#usage) |
| Cursor 与未来 Provider | Cursor 已注册，**待验证**配额与权限。未知 Provider **当前不支持**自动恢复。 | 在能力表显示实际状态。只有可绑定原会话、可读到适用额度且确认配置匹配的适配器才有资格启用。 |

## 最小接入取舍

先开发独立侧车，消费原生只读接口及已验证的事件，输出等待、人工接管和候选恢复。本机的现有 Agent API 足以做受控模拟。对所有符合授权条件的会话启用自动发送前，需要验证现版是否有能满足原子前置条件及持久收据的路径。在现有缺口下，建议向上游增加带轮次条件的原生恢复入口和结构化终止元数据，复用内部运行登记及 Provider Runtime。已安装 npm 包、内置 CLI 和生产数据库均可由现有 CloudCLI 维护。
