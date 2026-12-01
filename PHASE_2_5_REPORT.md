# 阶段 2.5 执行报告

本阶段完成方案简化、CloudCLI 本地登录与续期、微信适配准备，以及使用真实账户的生产只读验收。阶段同步目标为 GitHub 的 `main` 分支。

## 实际调整

| 保留 | 简化或推迟 |
| --- | --- |
| Python 侧车、Provider Adapter、全局发现、精确会话定位、JSON 多任务队列、进程锁、有限复查和通知合并 | 第一阶段曾将服务端原子接纳、持久收据和完整事件重放设为正式恢复的前置条件。现在优先验证原生接口是否适合单用户环境。结果歧义留给人工。其他 Provider 按需扩展。 |
| 现有测试、Codex 原生额度探针、生产路径只读观察 | 新增 `login` 和官方 JWT 响应头续期。加入复用现有 Hook 的 `send_wechat`，观察仍使用本地通知。没有调整队列结构或引入运行依赖。 |

本地测试命令为 `.venv/bin/python -m unittest discover -s tests -v`，**46 项通过**。新增测例覆盖交互登录请求、私有 JWT 文件、官方响应头续期、过期提示、回环限制、微信 Hook 开关和错误脱敏。微信使用本地替身验收，实际测试投递留在第三阶段。子 Agent 分别提供了 Codex 运行证据和 GitAutomation 前置条件核对，均纳入本报告。实际执行模型和推理强度未单独核验。

## CloudCLI 认证与生产观察

- CloudCLI 1.37.11 使用 `POST /api/auth/login`，请求为 JSON `username` 和 `password`，成功响应携带 `token`。操作者在 SSH 本机交互登录，JWT 保存于 `~/.config/cloudcli-autoresume/cloudcli.jwt`（`0600`）。侧车默认读取这个文件。
- JWT 有效期为 7 天。仍有效且超过一半寿命的 JWT 可在已认证 HTTP 请求中获得 `X-Refreshed-Token`。侧车更新请求头和私有文件。官方 `POST /api/auth/refresh` 同样要求有效 JWT。过期后重新交互登录并重启观察即可。Agent API key 用于 Agent 路由，用户 JWT 用于项目、会话、运行列表和聊天 WS。全局环境可另设实例级 API key，当前本机公开状态接口可直接访问。 [认证中间件](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/auth/auth.middleware.ts) · [登录路由](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/auth/auth.routes.ts)
- 用操作者配置的 `0600` 文件通过真实认证。只读发现获得 **8 个项目、32 个 Codex 会话、1 个活动运行**。抽样 6 个会话，均取得 app ID 与 Provider ID。5 个有已保存的模型与推理档位，3 个有已保存的权限模式。缺字段按未知处理。
- 成功订阅该活动运行并获得确认。短时被动观察未发生终止。一次按游标重连实测回放 3 个序列事件，未见缺口。新的会话创建、正常结束、取消和失败未在本轮生产观察期间发生，这些生命周期路径保留模拟测试证据。
- 用真实 CloudCLI 双 ID 匹配当前 Codex 线程，再核对唯一 rollout 的 `session_meta.id` 和 `cwd`。定向查看尾部，读到 `task_started` 与 `task_complete`，证明可在 WS 覆盖不足时按已知线程补查结构化完成事件。该样本没有结构化额度失败记录。第三阶段需要实证轮次关联、错误分类及后续人工接管，歧义继续保留为观察。验收只记录汇总值，省略会话 ID、路径和正文。

## Codex 计量范围

PM2 宿主服务配置及已保存的应用启动信息指向用户 `research`。用保存的 PATH 运行 1.37.11 的安装版解析器，选择了独立 npm Codex 入口 `/home/research/.nvm/versions/node/v22.23.4/bin/codex`，原生 CLI、内置 CLI 和 SDK 均为 0.166.0。启动配置未发现 `CODEX_HOME`、API key 或基础地址覆盖，预期 `CODEX_HOME` 为 `/home/research/.codex`。默认认证文件显示 ChatGPT 模式。当前沙箱无法独立查看活动服务及其子进程的实际环境。

已认证的生产 Provider 状态接口确认 Codex 0.166.0 和 `credentials_file`，返回的账号标签与探针使用的 ChatGPT 文件相符。实际运行对应 rollout 的 5 条额度元数据都标为 `codex` 桶，与上一阶段探针观察到的订阅桶一致。状态接口读取默认认证文件。账号标签和额度桶提供了同源证据，仍缺少该运行实际计量工作区及认证覆盖项的直接证明。暂保留未绑定状态。第三阶段按真实目标验证一次实际认证与模型路径，再配置本机单账户。检测到账户、计费或模型路径变化时暂停该绑定。

## 第三阶段路径

优先用 CloudCLI 原生 Agent API 或能保留原有效设置的 WS 路径，以 app ID 和 Provider ID 精确续跑。发送前核对失败回合、人工接管、取消、当前权限和适用额度。现有 JSON 仅持久化侧车的单次发送意图。原生 `409` 保留正在运行的任务。断线后核对该会话的运行证据，仍不明确则停止并通知。预检与发送之间仍可能插入并完成一次人工回合，侧车防重无法消除该竞争。先用隔离会话验收，不满足必要的权限或会话保真要求时保持观察。相关计划见 [架构](ARCHITECTURE.md) 和 [开发计划](DEVELOPMENT_PLAN.md)。

## GitHub 阶段同步

操作者已绑定经过核对的 GitHub SSH origin。GitAutomation `--prepare` 成功，将无提交的本地仓库准备为 `main`。阶段基线使用 GitAutomation 的精确清单提交，远端一致性以交付时的 `--verify` 回执为准。清单包括源码、配置示例、测试及相关文档。运行环境、状态、凭据和日志排除在外。 [GitHub 仓库](https://github.com/DyeDye-diyung/CloudCLIAutoResume)
