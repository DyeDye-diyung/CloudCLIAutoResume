# CloudCLIAutoResume

面向 CloudCLI 的 Python 侧车。默认只读观察，使用 Codex App Server 额度和原会话的结构化 rollout 证据。显式同意的会话可在计量绑定成功后通过 CloudCLI 原生 WebSocket 续跑。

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

## 有范围的恢复与微信

默认 `observe` 及 `dry-run` 只建立观察及队列。显式配置 `resume_session_ids`，并先取得本机的 `codex_binding_file` 后，可对这些会话启动前台恢复。

```bash
python -m cloudcli_autoresume --config /path/to/local-config.json run --mode resume
```

`resume_session_ids` 填真实 CloudCLI app 会话 ID，默认空列表。宿主校验可用 `python -m cloudcli_autoresume.providers.binding --help`，适用已有的隔离测试。只给验证过的模型填写 `codex_model_buckets`，例如隔离测试模型 `gpt-6.1-terra` 对应 `["codex"]`。首次绑定与变更后复核的步骤见 [第三阶段报告](PHASE3REPORT.md)。绑定状态保留在仓库外。当前测试范围覆盖 CloudCLI 1.37.11 和 Codex 0.166.0。

`resume_prompt` 可全局调整，程序会附上单次请求号用于事后关联。`launch_interval` 默认 30 秒，发送后会对共享范围的待办重新查询额度。`confirmation_timeout` 默认 120 秒。接纳与实际运行分开记录，发送结果不明确时等待证据，到期后提示人工。原生接口仍有最终预检与发送之间的竞争窗口。

`resume` 下 `wechat_enabled` 允许使用现有微信 Hook 的开关及私有配置。单条测试命令为 `python -m cloudcli_autoresume notify-test`。

## 配置与状态含义

- `poll_interval` 默认 5 秒，用于轻量运行列表检查。项目与会话分页发现默认每 45 秒执行一次。短任务可能在轮询间完成。
- `idle_quota_interval` 默认 900 秒。到期任务按账号和计量范围共享一批只读额度查询。实际重置时间来自服务商。`reset_buffer` 和重试参数只调节查询时机。
- `codex_executable` 可指定安装的原生 Codex 二进制。识别到 OpenAI npm 包入口时，自动定位其 Linux 原生二进制。`codex_auth_file` 默认为 `~/.codex/auth.json`。额度探针结果默认标为会话身份待验证。`codex_model_buckets` 可登记已经验证的模型与桶映射，默认留空。
- `observed` 表示已观察到中断或缺口，证据尚不完整。`waiting_quota` 等待可确认的额度。`ready` 是只读候选。`needs_attention` 需要人工核对。`accepted` 表示已观察到原生接纳，`resumed` 表示已有同线程新轮次的运行证据。
- 常规查询和普通会话结束不触发通知。额度事件按窗口合并，观察模式使用本地日志，默认使用北京时间。

[第三阶段报告](PHASE3REPORT.md) · [阶段 2.5 报告](PHASE_2_5_REPORT.md) · [第二阶段实现报告](PHASE_2_IMPLEMENTATION_REPORT.md) · [第二阶段测试报告](PHASE_2_TEST_REPORT.md) · [项目架构](ARCHITECTURE.md)
