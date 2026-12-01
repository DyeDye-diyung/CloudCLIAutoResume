# CloudCLIAutoResume

CloudCLI 1.37.11 的 Python 只读侧车。它观察当前用户可访问的项目、会话与运行，从 Codex App Server 读取额度，并按已验证的证据维护等待队列。第二阶段仅支持 `observe` 和 `dry-run`。两个模式都进行只读观察、调度和本地模拟通知。模拟派发通过测试替身运行。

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

缺少有效 JWT 时独立额度观察仍可运行。CloudCLI 1.37.11 的归一化事件缺少可直接用于恢复的失败轮次和实际权限证据。证据不足的原生事件留在 `observed`。

## 配置与状态含义

- `poll_interval` 默认 5 秒，用于轻量运行列表检查。项目与会话分页发现默认每 45 秒执行一次。短任务可能在轮询间完成。
- `idle_quota_interval` 默认 900 秒。到期任务按账号和计量范围共享一批只读额度查询。实际重置时间来自服务商。`reset_buffer` 和重试参数只调节查询时机。
- `codex_executable` 可指定安装的原生 Codex 二进制。识别到 OpenAI npm 包入口时，自动定位其 Linux 原生二进制。`codex_auth_file` 默认为 `~/.codex/auth.json`。额度探针结果默认标为会话身份待验证。`codex_model_buckets` 可登记已经验证的模型与桶映射，默认留空。
- `observed` 表示已观察到中断或缺口，证据尚不完整。`waiting_quota` 等待可确认的额度。`ready` 是只读候选。`needs_attention` 需要人工核对。`accepted`、`resumed` 在本阶段只来自合成测试。
- 常规查询和普通会话结束不触发通知。额度事件可按窗口合并，通知走本地日志替身。默认使用北京时间。

[阶段 2.5 报告](PHASE_2_5_REPORT.md) · [第二阶段实现报告](PHASE_2_IMPLEMENTATION_REPORT.md) · [第二阶段测试报告](PHASE_2_TEST_REPORT.md) · [项目架构](ARCHITECTURE.md)
