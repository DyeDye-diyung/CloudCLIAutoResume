# 第一阶段环境调查

调查日期为 2026-12-01。操作用户为 `research`，项目目录为 `/home/research/workspace/projects/CloudCLIAutoResume`。本阶段读取安装包、系统状态与必要配置，查询账户额度，并在临时回环服务中以合成数据测试 CloudCLI 路由。

## 实际安装与运行

| 项目 | 本机观察 |
| --- | --- |
| CloudCLI | 全局 npm 包 `@cloudcli-ai/cloudcli@1.37.11`。回环 `127.0.0.1:3001` 的首页返回 200，页面引用的入口 JS 与安装包对应。最新正式版也是 1.37.11。 |
| Node.js / Python | nvm Node.js 22.23.4，系统 Python 3.12.3。第一版可用现有 Python。 |
| PM2 | 安装版本 7.1.2。宿主 `pm2-research` 为 `active (running)`、`enabled`。存在 `cloudcli-ui` PID 文件与 PM2 RPC socket，当前执行环境的 `/proc` 无法核对该服务 PID。 |
| CloudCLI 启动方式 | `/home/research/services/cloudcli/start.sh` 从研究工作区执行 `cloudcli`，设置 Node PATH、HOST、PORT、SERVER_PORT 和工作区根目录。回环监听通过 `ss` 核实。 |
| Codex | 独立 `codex-cli 0.166.0`，CloudCLI 内置 CLI 与 SDK 均为 0.166.0。该版本安装包的实际解析器在同版本时优先选 PATH 上的独立 CLI，本次在当前环境调用解析器也选中了独立 CLI。PM2 进程内最终子进程路径未独立核验。 |
| Claude Code | 未找到独立 PATH 入口。CloudCLI 内有 Claude Agent SDK 0.3.332 及同版本 Linux 包，其二进制自报 Claude Code 2.1.332。现有账号和用量接口未测试。 |
| OpenCode | CloudCLI 注册了 OpenCode，安装 `@opencode-ai/sdk@1.19.6`。其运行时仍需外部 CLI。PATH 和检查的常用二进制位置未找到 CLI，存在用户配置与数据目录。实际私有路径、后端及登录状态未知。 |
| Antigravity / Gemini CLI | 未找到 `agy`、`antigravity`、`gemini` 的 PATH 入口。当前 CloudCLI Provider 注册表中没有这两个 ID。 |
| Cursor | 注册表有 `cursor`。本阶段未验证其实际登录或额度能力。 |
| GitAutomation | 固定入口存在。本目录是尚无提交的 Git 仓库，当前分支为 `master`，没有配置远端。第一阶段是文档交付，未触发 VPS 规范第 13.4 节的项目最终发布。 |

CloudCLI 包目录为 `/home/research/.nvm/versions/node/v22.23.4/lib/node_modules/@cloudcli-ai/cloudcli`。针对源码的本机判断取自该包的 `dist-server`。服务运行证据取自回环请求和 systemd 状态。历史环境说明记录过 1.37.8 和内置 Codex 路径，本次以安装包与探测结果为准。[CloudCLI 最新发布](https://github.com/siteboon/claudecodeui/releases/latest) · [Codex 二进制选择](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/list/codex/codex-cli.ts) · [Provider 注册表](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/providers/provider.registry.ts)

## CloudCLI 服务和认证

- 本机只读请求中，`GET /api/auth/status` 返回 200。无凭据请求 `GET /api/agent/capabilities`、`GET /api/providers/sessions/running` 和 `GET /api/scheduled-messages` 均返回 401。Agent API 在自托管模式使用 CloudCLI API key，Provider/Session API 和聊天 WS 走 CloudCLI 用户认证。后续应按两个入口的实际认证要求接入。
- 已使用 1.37.11 安装包的真实 Agent 路由、合成鉴权和合成运行器测试两套会话 ID、项目与 Provider 校验、显式权限与推理参数、运行中返回 409。测试只监听一个临时回环端口，结束即关闭。
- 本阶段未创建 CloudCLI API key、未读取浏览器凭据或 CloudCLI 数据库、未枚举现有会话正文。生产会话的认证、映射和恢复仍须在后续用专用测试会话验收。 [Agent API 源码](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/agent/agent.routes.ts) · [服务器路由挂载](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/index.ts)

## Codex 账户只读探测

用 CloudCLI 同版本的内置 Codex 二进制，在临时目录通过 stdio 启动独立 App Server。沿用本机同一 ChatGPT 账户的有效访问认证。临时进程只收到内存文件中去掉可用刷新凭据的认证快照。依次调用 `initialize`、`initialized`、`account/read`（`refreshToken: false`）和 `account/rateLimits/read`。输出只保留桶、使用率、窗口及时间，未打印账户标识、认证材料或响应全文。没有发起模型回合。 [OpenAI Docs 的账户额度协议](https://learn.chatgpt.com/docs/app-server#account-and-rate-limits)

观测于北京时间 **2026-12-02 01:19:29**（UTC 2026-12-01 17:19:29）。当次响应只有 `codex` 桶，`rateLimitReachedType` 为空。数值仅代表该采样时刻。

| 服务商返回字段 | 用量 | 重置 Unix 秒 | 重置 UTC | 重置北京时间 |
| --- | ---: | ---: | --- | --- |
| `primary`，300 分钟 | 已用 40% | 1796160340 | 2026-12-01 21:25:40 | 2026-12-02 05:25:40 |
| `secondary`，10,080 分钟 | 已用 56% | 1796658952 | 2026-12-07 15:55:52 | 2026-12-07 23:55:52 |

这次确认了单一账户的两个窗口可直接读取。模型专项桶、已经耗尽及刷新后的读数、带短期限流的失败回合和生产 CloudCLI 运行时使用的实际认证身份仍待核验。正式探针应通过已认证的 Codex 进程读额度。部署前要验证所用认证范围与原任务一致，以及探针与运行时并发时的认证生命周期。

## 微信通知与复用

- `/home/research/.codex/hooks.json` 注册了 `PermissionRequest` 和 `Stop`，引用 `/home/research/.codex/hooks/wxpush_notify.py`。现有脚本用状态标记筛选 Stop，时间使用 `Asia/Shanghai`。
- `/home/research/.codex/hooks/wxpush.json` 为 `0600`，启用开关为真，配置中的两个 HTTPS URL 的主机与端口均匹配 `go-wxpush.hymu.edu.gr:30443`。检查输出仅包含键名、开关和匹配结果。
- 建议在独立通知模块中复用现有 `send_wxpush(title, content)`，并在调用前检查现有启用开关。该函数有 5 秒超时、TLS 校验和 `errcode` 校验。原有 Hook 主入口专门处理 Codex Hook 载荷。第一阶段未发送测试微信消息，投递有待后续验收。

## 本阶段命令与证据来源

使用了 `git status`、`git remote`、`type -P`、`node --version`、CLI `--version`、`systemctl show pm2-research`、`ss`、回环 `curl` GET、安装文件和配置结构的定向读取，以及 Python stdio 探测和 Node 路由断言。PM2 的运行信息来自宿主 systemd 和回环服务。CloudCLI、Codex、PM2、Webhook 全局配置和运行实例均未修改。
