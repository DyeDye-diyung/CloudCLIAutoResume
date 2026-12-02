# 第四阶段生产部署与验收

## 实现范围

- `auto` 无需配置 app ID。全部可访问项目及会话参与观察，新项目和会话由原分页发现自动加入。首次启用 `auto` 记录持久化边界，既有历史失败保留为观察记录。重启恢复有效待办及发送意图。
- Codex 的已核验 ChatGPT 实例账号共享一次额度查询及同一个状态。同一个订阅下的多个模型和项目共同等待 5 小时与周窗口，以真实额度复查为准。两次相邻派发之间按账户留出启动间隔并重新查询。出现独立或含义不明的计量标识时保留人工处理。OpenAI 的 App Server 协议允许返回多个计量标识，因此同一个账号本身无法证明任何未来新增计量范围共用这组额度。 [OpenAI Docs · Codex App Server](https://learn.chatgpt.com/docs/app-server#6-rate-limits-chatgpt)
- Claude Code、OpenCode、Cursor 保留观察。当前 CloudCLI 1.37.11 未直接注册 Gemini 和 Antigravity。没有真实额度来源的 Provider 不派发。独立厂商的等待、快照及启动间隔在隔离测试中独立，真实环境目前只有 Codex 可验收。
- 失败轮次的 Model ID、推理等级、权限和必要选项原样存盘。恢复请求显式传模型、推理等级及权限，原项目和 Provider 线程由原生接口按 app ID 精确解析并在发送前核对。新轮次须匹配单次请求、双 ID、模型、推理等级、实际权限和账号计量证据。证据不足或出现差异时保留任务并通知人工。缺少监控覆盖和结构化轮次证据的失败留给观察。
- CloudCLI 原生接口的最终预检和 WebSocket 发送间仍有竞争窗口。正在运行的冲突由原生接口拒绝，极短的人工回合仍可能在两步之间完成。侧车只约束自身的发送意图，结果不明时对账，超期转人工。正常完成及例行额度查询保持静默。

## 实际验证

| 场景 | 结果 |
| --- | --- |
| 本机全局 `observe`、`dry-run` | JWT、生产 HTTP 分页及运行事件订阅可用。采样为 8 个项目、33 个 Codex 会话、1 个运行会话。无符合条件的中断或历史待派发候选。新增项目和会话的发现通过隔离接口测试。 |
| 查询真实额度 | 只读取得 `codex` 实际 300 分钟及 10,080 分钟窗口和服务端重置时刻。第三阶段 SSH 已验证实际工作区、订阅、进程和二进制。当前会话无法访问宿主 `/proc` 或更新私有配置，实例绑定尚待 SSH 升级。 |
| 原会话恢复 | 第三阶段已用合成失败触发真实隔离恢复，双 ID、模型、`low`、权限和上下文保留。第四阶段用现有真实 rollout 验证可读取扩充后的运行参数，新增模拟涵盖 `high`、`medium`、`low`、模型及 Provider 保真、历史边界、发送后参数变化与无可用模型。 |
| 微信 | 第三阶段 Go-WXPush 已接收真实测试；第四阶段沿用该通道，使用模拟测试核对通知合并、异常及北京时间。 |
| 进程及资源 | 已认证前台侧车接受 SIGTERM 后以 0 退出。空闲 11 秒样本 RSS 29,536 KiB，CPU 在采样分辨率内为 0%。`check --auto-ready` 含一次真实额度探针约 2.08 秒，累计 CPU 时间约 1.13 秒，峰值 RSS 158,340 KiB。核验门槛在仍使用第三阶段绑定时正确返回失败。 |
| PM2 | 使用独立临时 PM2 目录验证了单实例 fork、关闭 watch、异常 SIGKILL 重启、保存进程清单和优雅停止。宿主现有 `pm2-research.service` 为 enabled、active，启动入口为 `pm2 resurrect`；`cloudcli-ui` online。生产侧车尚未注册，生产侧车资源和开机恢复仍待宿主部署后观察。 |
| 自然额度耗尽 | 观察窗口内未发生。真实耗尽、刷新、原会话续跑及业务通知的完整链路留给正式运行后的自然验收。 |

本地回归 **83 项通过，0 项失败**。覆盖多个项目和会话、共享额度、不同厂商独立、状态重启、人工接管、冲突、发送不明和通知故障。此前三个子 Agent 分别完成额度适配、失败轮次证据及只读宿主检查，主 Agent 完成集成及回归。实际交付环境阻止写入宿主 PM2、私有配置及两个全局文档。继续使用已有 `.venv`，保留第三阶段隔离会话和验收记录。

## 生产前增量验收 · 额度提前恢复

有 Codex 待办时，侧车复用一条隔离的 App Server stdio 连接。`account/rateLimits/updated` 唤醒队列，同一账号的任务共享一次新的 `account/rateLimits/read`。只有读到全部阻塞窗口可用才调度，订阅窗口的旧预计重置时间只参与安排复查。服务商明确返回的临时限流重试时间仍生效。App Server 通知缺失或断开时按 `waiting_quota_interval` 复查，默认 60 秒。无待办时关闭长连接，恢复默认 900 秒的空闲查询。代码只调用只读额度接口。 [OpenAI Docs · Codex 账户额度协议](https://learn.chatgpt.com/docs/app-server#6-rate-limits-chatgpt)

- 模拟 App Server 验证事件即时唤醒、在同一连接上重新查询、合并重复通知和读回声，以及断线后轮询和重新接入事件。
- 可控时钟验证 5 小时额度提前恢复后，多会话共享查询并按既定启动间隔逐个恢复。周额度提前恢复可由 60 秒后备轮询发现。接口仍返回旧限制、或 5 小时窗口已恢复但周额度仍受限时，任务保持等待。
- 新快照持久化服务端返回的各窗口重置时间。全部窗口恢复后清除任务的等待预计时间，派发后保留快照供查询并标记为待复查，后续派发须取得新快照。重复事件不会使同一失败回合再次派发。
- 本机真实只读验证在同一条 stdio 连接上成功完成两次查询，取得 5 小时和周额度并释放子进程。5 秒空闲样本未收到主动通知。本次未使用真实重置卡，网页、桌面端或 CLI 手动重置后的跨客户端推送仍待观察。

## 宿主启用和发布

用 `research` 登录 SSH。以下命令依次升级旧绑定、运行真实观察和 dry-run、通过自动启用门槛，再启动唯一的侧车。前一步未通过时后续步骤不执行。

```bash
cd ~/workspace/projects/CloudCLIAutoResume
.venv/bin/python -m cloudcli_autoresume.providers.binding --promote-instance &&
.venv/bin/python -m cloudcli_autoresume run --mode observe --once &&
.venv/bin/python -m cloudcli_autoresume run --mode dry-run --once &&
.venv/bin/python -m cloudcli_autoresume status &&
.venv/bin/python -m cloudcli_autoresume check --auto-ready &&
pm2 start ecosystem.config.cjs --only cloudcli-autoresume --env auto
```

若首条命令报告宿主绑定已失效，可用第三阶段 `AutoResume-Test-01` 按[原采集步骤](PHASE3REPORT.md)补证，在命令中加 `--instance`，成功后继续。首次启用后检查 `pm2 status` 和 `.venv/bin/python -m cloudcli_autoresume status`。两项服务同时 online 且侧车状态显示 `auto`、Codex 绑定为 `verified` 时，执行下列保存与登记命令。这样现有开机服务会恢复侧车，生产开机验收可等下一次自然重启。

```bash
pm2 save
patch -d "$HOME" -p1 < deploy/global-AGENTS.patch
patch --binary -d "$HOME" -p1 < deploy/global-VPS_ENVIRONMENT.patch
```

两份补丁已通过只读试应用，实际全局文档待宿主操作。阶段代码先同步到 `dev/phase-4-production`，生产上线和全局登记确认后再按 GitAutomation 快进主线并核验远端。开发分支清理须以已合并为前提，现有 GitAutomation 版本没有删除分支入口。
