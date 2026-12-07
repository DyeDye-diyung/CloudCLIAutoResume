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

首次绑定或变动超出自动复核范围时，选择 `AutoResume-Test-01` 按[第三阶段宿主采集步骤](PHASE3REPORT.md)重新核对，并在命令增加 `--instance`。宿主上可用 `python -m cloudcli_autoresume.providers.binding --promote-instance` 将仍有效的第三阶段绑定升级为实例绑定。绑定状态保留在仓库外。同安装的 CloudCLI 重启可复用已验证的身份和运行时证据。不同项目或模型共用经验证的一个账户额度快照。服务商若报告无法确认的独立计量范围，相关任务转人工。Claude Code、OpenCode、Cursor 仅观测。官方生产 CloudCLI 继续独占 Codex 自动恢复。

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

## Antigravity 并行观察

侧车可观察现有 fork `127.0.0.1:3102`。`antigravity_enabled` 默认关闭。启用后，同一个 PM2 侧车以独立线程观察 fork。Codex 继续使用原鉴权、状态和调度。fork 使用独立的 `~/.config/cloudcli-autoresume/antigravity.jwt` 和 `<state_dir>/antigravity/`，只订阅 Antigravity 运行。网页和原生 ID 分开核对。存储的会话标题使用 app ID，避免保存网页摘要。

| Codex 验收基线 | fork 当前证据 |
| --- | --- |
| 分页发现、运行观测与断线重连 | 原生 HTTP、WS 增量重放、运行 ID 和流代际核对已实现。可用精确原生 ID 查询本机 agy 工作区和最后用户步骤。缺帧、后台活动及原生失败轮次无法关联时保留观察。 |
| 额度中断分类、账户和计量绑定 | fork 只读额度接口调用官方 agy，轮询显示模型组的五小时和周额度。现有接口没有可关联的额度更新事件，也没有失败轮次与 Google 账号及具体额度窗口的同源证据。额度快照保持未绑定。 |
| 历史时间边界、重启状态、去重及人工接管 | fork 独立保存观察游标、时间边界和去重状态。已观察到的批准、取消和后续活动保留原调度器的处理。当前未建立可发送的 Antigravity 等待任务。 |
| 隔离恢复、显式原设置、接纳与运行对账 | fork 原生 `chat.send` 用 app ID 定位，ACP `session/load` 针对原生 ID。fork 丢弃 ACP 结构化终止字段，模型设置失败可以沿用原模型，HTTP 设置只代表网页保存的选择，WS 帧缺少一次性请求号到原生轮次的关联。当前各模式的 Antigravity 有效模式均为 `observe`。 |
| 实例重启和升级复核 | 核对实例标记、HTTP 版本、进程、监听、安装和数据目录，以及 fork 配置实际指定的 agy。检测同安装重启、两个程序分别或同时变化。实例身份变化进入隔离，已识别变化可经既有 Go-WXPush 通知。Google 账号变更无法从当前接口可靠识别，账号始终未绑定。 |

独立额度探测使用 `GET /api/providers/quota?provider=antigravity&refresh=true`。该 fork 在宿主上执行官方 `agy --print /usage --output-format json`，对应 agy 1.5.22 起提供的 `agy usage --json`。侧车一次只进行一个额度读取，默认空闲每 900 秒查询，读失败时有界退避。测试替身验证窗口提前变化与失败去重。实际侧车不会使用重置卡。 [Google Antigravity 额度文档](https://antigravity.google/docs/cli/commands/usage/)

### 宿主隔离验收

在 VPS 的 `research` SSH 会话中运行。网页登录账号与 Google OAuth 分开。交互登录使用 fork 网页账号，JWT 只写入私有文件。先使用临时侧车状态目录。

```bash
cd /home/research/workspace/projects/CloudCLIAutoResume
.venv/bin/python -B -m cloudcli_autoresume login --instance antigravity
antigravity_check_dir="$(mktemp -d /tmp/antigravity-autoresume.XXXXXXXX)"
trap 'rm -r -- "$antigravity_check_dir"' EXIT
printf '{"state_dir":"%s","wechat_enabled":false}\n' "$antigravity_check_dir" > "$antigravity_check_dir/config.json"
.venv/bin/python -B -m cloudcli_autoresume --config "$antigravity_check_dir/config.json" check --instance antigravity --quota
.venv/bin/python -B -m cloudcli_autoresume --config "$antigravity_check_dir/config.json" run --instance antigravity --mode observe --once
.venv/bin/python -B -m cloudcli_autoresume --config "$antigravity_check_dir/config.json" status --instance antigravity --json
```

检查应返回 `cloudcli.authenticated: true`。可以给 `check` 加 `--session-id <专用试点网页会话 ID>`，核对 `session.mapping: matched`、两个 ID、准确项目路径和后台状态。`check --instance antigravity --auto-ready` 当前返回 2，显示缺失证据。第一次观察会为已活动的运行建立边界，短任务在轮询间完成时只会保留可取得的证据。

`agy_auth.authenticated` 单独表示引擎登录状态。`account_identity_reported` 仅表示认证接口是否返回身份字段，账号原值不输出。`session.stored_options` 来自 fork 的会话设置，`session.native_model` 来自同一原生用户步骤后出现的模型记录。遇到后续输入、日志截断或模型不一致时，原生模型保持未知。

在现有专用试点上已执行一次健康续聊。JWT WebSocket 登记了新 fork 运行，并返回成功终态。原生转录在同一会话写入了带单次测试标记的第 62 个用户步骤，记录的实际模型为 `gemini-4-neon-high`。请求带原 `acceptEdits` 模式，安装版的 ACP 路径须确认模式才发送 prompt。原生摘要比 WS 终态更晚进入空闲，随后经只读复查确认空闲。权限配置细节、服务端幂等回执及真实额度中断仍待端到端验收。

安装版 agy 1.5.25 的认证接口实测没有返回账号标识。ACP 标准的停止原因没有额度类型，公开反馈也记录了 agy 将耗尽报告为消息文本的路径。fork 的 Agent HTTP 接口只接受 Antigravity 的 `bypassPermissions`，原权限验收走 JWT WebSocket。自动派发仍需要同一失败轮次的结构化额度与计量证据，以及严格设置核对、单次接纳和原生运行的关联。 [ACP 停止原因](https://agentclientprotocol.com/protocol/v1/prompt-turn#stop-reasons) · [agy 额度错误反馈](https://github.com/google-antigravity/antigravity-cli/issues/1485)

### 维护窗口启用独立观察

隔离验证后，以 `research` 在既有维护窗口更新私有配置。命令保留现有配置项，并复用原 PM2 实例与 `auto` 模式。

```bash
cd /home/research/workspace/projects/CloudCLIAutoResume
.venv/bin/python -B - <<'PY'
from pathlib import Path
from tempfile import NamedTemporaryFile
import json

path = Path.home() / ".config/cloudcli-autoresume/config.json"
path.parent.mkdir(mode=0o700, exist_ok=True)
values = json.loads(path.read_text()) if path.exists() else {}
values["antigravity_enabled"] = True
with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as output:
    json.dump(values, output, ensure_ascii=False, indent=2)
    output.write("\n")
Path(output.name).replace(path)
PY
pm2 restart ecosystem.config.cjs --only cloudcli-autoresume --env auto
.venv/bin/python -B -m cloudcli_autoresume status --json
.venv/bin/python -B -m cloudcli_autoresume status --instance antigravity --json
```

生产应继续显示 `auto`、原 Codex 绑定及已有状态。fork 应显示 `effective_mode: observe`、独立发现统计和未绑定的额度。复核通过后用 `pm2 save` 保存现有开机清单。

[第四阶段报告](PHASE_4_REPORT.md) · [第三阶段报告](PHASE3REPORT.md) · [阶段 2.5 报告](PHASE_2_5_REPORT.md) · [第二阶段实现报告](PHASE_2_IMPLEMENTATION_REPORT.md) · [第二阶段测试报告](PHASE_2_TEST_REPORT.md) · [项目架构](ARCHITECTURE.md)
