# CloudCLIAutoResume

面向 CloudCLI 的 Python 侧车。全局发现现有和新增项目及会话。默认只读观察。启用 `auto` 并通过宿主账户核验后，Codex 按同一 ChatGPT 订阅的共享额度排队，通过 CloudCLI 原生 WebSocket 恢复满足条件的原会话。

## 安装与运行

在 VPS 的项目目录使用 Python 3.12。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m cloudcli_autoresume check
python -m cloudcli_autoresume run --mode observe --once
python -m cloudcli_autoresume run --mode observe
```

管理命令

```bash
python -m cloudcli_autoresume status
python -m cloudcli_autoresume status --json
python -m cloudcli_autoresume check --quota
python -m cloudcli_autoresume cancel <task-id>
python -m unittest discover -s tests -v
```

`check --quota` 做一次无推理的 App Server 额度查询。`run --once` 执行一轮并写入状态，适合诊断。`cancel` 取消本地任务。前台程序通过 Ctrl-C 或 SIGTERM 退出。退出后可用原配置重启。

默认读取 `~/.config/cloudcli-autoresume/config.json`。不存在时使用 [示例配置](config.example.json) 的默认值。`--config /path/config.json` 放在子命令前。状态文件默认在 `~/.local/state/cloudcli-autoresume/state.json`，目录要求归当前用户所有且权限为 `0700`。一个状态目录对应一个 CloudCLI URL 与登录用户。程序会检查已保存的观察游标是否属于正在使用的用户和 URL。

## CloudCLI 只读认证

通过 SSH 以 `research` 进入项目目录，交互登录一次。

```bash
cd ~/workspace/projects/CloudCLIAutoResume
.venv/bin/python -m cloudcli_autoresume login
.venv/bin/python -m cloudcli_autoresume check
```

登录命令向本机 `POST /api/auth/login` 发送 JSON 用户名和密码。密码由终端隐藏输入，返回的 JWT 直接保存到 `~/.config/cloudcli-autoresume/cloudcli.jwt`，权限为 `0600`。侧车自动读取此文件，已有私有 JWT 文件可用 `CLOUDCLI_USER_TOKEN_FILE` 指定。用户 JWT 用于项目、会话和 WS，Agent API key 用于 Agent 入口及可选的状态交叉核对，不代替用户 JWT。

CloudCLI 1.37.11 签发 7 天 JWT。认证请求越过半程时服务端可通过 `X-Refreshed-Token` 续期。侧车复用该响应头，更新下一次连接和私有文件。CloudCLI 也有需有效 JWT 的 `POST /api/auth/refresh`。已过期时重新执行 `login`，再重启观察进程。 [本机版本认证实现](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/auth/auth.middleware.ts)

缺少有效 JWT 时独立额度观察仍可运行。CloudCLI 1.37.11 的归一化事件由已知 Provider UUID 的结构化 rollout 补证。失败轮次、权限或计量证据不足时，任务保留为 `observed` 或转入人工处理。

## 全局恢复与微信

`observe` 与 `dry-run` 只观察、查询额度和记录候选。`status --json` 的 `discovery` 与 `provider_summary` 分别显示发现统计和各 Provider 的绑定、额度、任务状态及原因。`auto` 对通过验证的 Codex 会话自动判断资格。第一次启动 `auto` 时记录边界，边界前的失败轮次只能观察。重启保留边界、有效等待队列及已发送任务的对账状态。

```bash
python -m cloudcli_autoresume run --mode observe --once
python -m cloudcli_autoresume run --mode dry-run --once
python -m cloudcli_autoresume status
python -m cloudcli_autoresume check --auto-ready
```

在 `auto` 模式下，原路径上的 Codex 可执行文件更新或已识别的本地设置变动后，侧车会自动复核实例绑定。项目受信任状态、默认模型和沙箱为此类本地设置。侧车使用 Codex 的只读额度接口检查原 ChatGPT 账号及计量范围，并核对 CloudCLI 选择的实际可执行文件。绑定保存成功后通过现有微信 webhook 通知一次。复核期间或证据不足时，侧车继续观察，原因可用 `status` 查看。配置变动后，只有重新核验完成后开始的轮次具备自动续跑资格。

首次绑定或变动超出自动复核范围时，选择 `AutoResume-Test-01` 按[第三阶段宿主采集步骤](PHASE3REPORT.md)重新核对，并在命令增加 `--instance`。宿主上可用 `python -m cloudcli_autoresume.providers.binding --promote-instance` 将仍有效的第三阶段绑定升级为实例绑定。绑定状态保留在仓库外。同安装的 CloudCLI 重启可复用已验证的身份和运行时证据。不同项目或模型共用经验证的一个账户额度快照。服务商若报告无法确认的独立计量范围，相关任务转人工。Claude Code、OpenCode、Cursor 仅观测。当前 CloudCLI 未注册 Gemini 或 Antigravity。

每个任务独立保存实际失败轮次的模型、推理等级、原权限及其它有效选项。恢复前复核双 ID、路径、活动状态、原参数、计量和所有阻塞窗口，发送时明确指定原模型、推理等级和权限。项目或 Provider 映射由 CloudCLI 根据精确 app ID 解析。候选与实际恢复使用相同资格条件。模型不可用或参数缺失、变化、恢复后无法确认时，保留状态并提示人工。第三阶段隔离模式 `resume` 仍可通过 `resume_session_ids` 指定测试会话。`auto` 无需填写此项。

`resume_prompt` 可全局调整，程序附上单次请求号用于对账。`launch_interval` 默认 30 秒，同一账户按间隔启动恢复，并在下一次发送前重查额度。`confirmation_timeout` 默认 120 秒。原生接纳后仍需匹配原线程的新运行轮次及原运行设置。发送结果不明确时只对账，超时提示人工。原生接口的最终预检与发送之间仍有竞争窗口。

`auto` 和 `resume` 可通过 `wechat_enabled` 复用现有 Go-WXPush Hook。单条验证命令为 `python -m cloudcli_autoresume notify-test`。常规查询和普通会话结束无通知。

## PM2 管理

在 `research` 的 SSH 会话内，完成实例绑定和上述检查后，可启动单实例侧车。

```bash
pm2 start ecosystem.config.cjs --only cloudcli-autoresume --env auto
pm2 status
pm2 save
```

`pm2 save` 将当前进程清单交给现有 `pm2-research.service` 在开机时恢复。服务日志在 `~/.local/state/cloudcli-autoresume/service.log`，滚动保留 4 个最多 1 MiB 的文件。要临时停用发送并继续观察，用 `pm2 restart ecosystem.config.cjs --only cloudcli-autoresume --env observe`。完全停止用 `pm2 stop cloudcli-autoresume`。需要跨重启保留变更时再次执行 `pm2 save`。

## 配置与状态含义

- `poll_interval` 默认 5 秒，用于轻量运行列表检查。项目与会话分页发现默认每 45 秒执行一次。短任务可能在轮询间完成。
- `waiting_quota_interval` 默认 60 秒。有 Codex 待办时复用一条 App Server 连接，收到 `account/rateLimits/updated` 就唤醒队列并重新读取额度；通知缺失或连接断开时按该间隔复查。以最新快照中的全部阻塞窗口为准，因此手动使用重置卡或服务商提前刷新都可以提前恢复。原生临时限流的重试时间继续生效。
- `idle_quota_interval` 默认 900 秒。无待办时关闭额度事件连接并降低查询频率。同一账号的到期任务共享只读查询。`reset_buffer` 和重试参数只影响计划复查的时间。
- `codex_executable` 可指定安装的原生 Codex 二进制。识别到 OpenAI npm 包入口时，自动定位其 Linux 原生二进制。`codex_auth_file` 默认为 `~/.codex/auth.json`。历史配置里的 `codex_model_buckets` 已废弃，由宿主账号核验及本轮额度证据确定适用范围。
- `observed` 表示已观察到中断或缺口，证据尚不完整。`waiting_quota` 等待可确认的额度。`ready` 是只读候选。`needs_attention` 需要人工核对。`accepted` 表示已观察到原生接纳，`resumed` 表示已有同线程新轮次的运行证据。
- 常规查询和普通会话结束不触发通知。额度事件按窗口合并，观察模式使用本地日志，默认使用北京时间。

[第四阶段报告](PHASE_4_REPORT.md) · [第三阶段报告](PHASE3REPORT.md) · [阶段 2.5 报告](PHASE_2_5_REPORT.md) · [第二阶段实现报告](PHASE_2_IMPLEMENTATION_REPORT.md) · [第二阶段测试报告](PHASE_2_TEST_REPORT.md) · [项目架构](ARCHITECTURE.md)
