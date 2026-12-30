# CloudCLIAutoResume 架构

## 运行方式

`research` 用户运行一个 Python 侧车，通过回环地址访问现有 CloudCLI。CloudCLI 客户端负责全局项目、会话及运行观察，Provider Adapter 负责结构化错误和真实额度。`observe` 和 `dry-run` 只观察，`auto` 使用同样的观察数据对通过资格检查的 Provider 开启恢复。

```text
cloudcli_autoresume/
  __main__.py   # login / run / check / status / cancel / mark-antigravity-quota
  antigravity.py # fork 双 Provider（Antigravity + Codex）观察、落盘核验与三场景诊断
  autoresearch_wake.py # Colab 登记发现、原会话核验、单次派发与接续通知
  auth.py       # 交互登录和 CloudCLI 私有 JWT 文件
  cloudcli.py   # HTTP、WS、跨入口会话定位与短轮次按 runId 重放
  scheduler.py # 排队、跨入口共享线程单次派发锁、到期复查和核对
  state.py     # JSON 和进程锁
  notify.py    # 通知合并和 Go-WXPush 适配
  providers/rollout.py  # 有界向后扩展流式读失败和新轮次证据（含 Codex 0.179+ 可选字段）
  providers/binding.py  # 官方与 fork 独立宿主运行时及同账号计量绑定证据
  providers/
    antigravity.py # fork 实例核验、模型组额度与原生轨迹库结构化错误校验
    base.py    # 统一事件、额度和能力
    codex.py   # Codex App Server 只读额度
    recovery.py # Codex 失败轮次补证与续跑确认
```

默认 JWT 在 `~/.config/cloudcli-autoresume/cloudcli.jwt`，模式为 `0600`。使用 CloudCLI 登录与官方刷新响应头。状态位于 `~/.local/state/cloudcli-autoresume/state.json`，用 `flock` 和同目录原子替换保护。保留事件游标、未结任务、额度摘要、发送意图和通知状态。记录 app ID、Provider ID、项目路径及已确认的失败回合，省略凭据、对话正文和原始错误载荷。

## Colab 科研接续

`WakePoll` 在现有侧车中只读查询 AutoResearch 的 `colab-wake.v1` 登记。AutoResearch 判断整项任务或组是否就绪，侧车按前台运行、原生轮次和原设置核对接续目标。科研接续以正常结束的原轮为前提，独立于下文的额度中断判断。发送意图和回执按请求号保存在主状态的 `wakes` 中，结果未知时只对账。详见 [登记与回退](README.md#autoresearch-colab-任务完成后的原会话接续)。

## 观察与额度

1. 分页发现全部可见项目和会话，订阅已知活动运行。CloudCLI WS 只为活动运行提供有限重放。短任务可能在轮询之间结束，缺口保留为观察状态。
2. 额度分类优先使用已验证的结构化 Provider 错误。可针对同时满足 app ID、Provider UUID 和项目目录的单份 Codex rollout，采用短尾快路径与有界向后扩展流式行解析（最高 256 MiB）从观察边界读取必要的轮次事件。确认轮次开始、结构化终止原因、取消及后续轮次。缺少可靠对应关系或超出扫描上限时记录脱敏原因并停止在观察状态。常规文本、通用 Webhook 和裸 429 无法证明额度中断。
3. Codex 宿主实例绑定按入口独立核对运行时、实际可执行文件解析器、认证来源和订阅工作区：官方 `3001` 校验 `codex_sdk_ts / exec`，新 fork `3102`（`v2.32.0+` `codex app-server`）独立校验进程环境、`codex-cli-path.js` 解析器与 `cloudcli / vscode` 创建身份，禁止放宽全局白名单或直接复用未核验绑定。每个精确失败轮次须证明原项目配置、线程创建身份、实际运行设置（兼容 Codex `0.179.0+` 默认省略 `cyber_access_program` 并拒绝非标准 `daybreak_*`）和计量范围与绑定相符。账户、认证方式、计费入口或运行时变化时重新核对。
4. 使用服务商给出的重置时间安排复查，同一计量范围合并查询。只有适用的所有窗口在新鲜快照中可用时才考虑恢复。未知数据和瞬时失败走有限退避，超出后进入人工处理。

## 原会话恢复

- CloudCLI 1.37.11 / 1.37.13 与新 fork `v2.32.0+` 使用有 JWT 的原生 WebSocket `chat.send`，由服务器按 app ID 解析原项目和 Provider 线程。侧车从失败轮次读取模型、推理等级、同轮结构化协作模式证据及实际权限（Codex 两入口 `CodexPermissionMode` 与侧车 `_RESUME_PERMISSIONS` 均严格限定为普通模式 `default`、`acceptEdits` 与原生 `danger-full-access` 对应的无限制模式 `bypassPermissions`；`plan` 仅属于 Antigravity 权限模式，不映射到 Codex），并显式提交原模型、推理等级及权限模式。`auto` 在首次启用时记录时间边界，仅处理其后出现的确切失败。`resume_session_ids` 仅用于第三阶段隔离模式。
- 发送前读取最新轮次与活动状态，复核取消、人工接管、后台工作、归档、认证计量和设置。用现有进程锁把本侧车的同一失败回合去重并落盘发送意图。收到 `RUN_IN_PROGRESS` 时保留现有运行。结束后若人工已经接续，撤销本地任务。
- WebSocket 接纳与实际开始分开。只有对原线程、与本次发送对应的新回合提供明确运行证据才确认成功。发出后断线或重启时只核对事件和对应会话，仍不明确则暂停并通知。避免盲发第二次。
- **已知竞争窗口。** 安全预检与原生发送是两次操作。一次人工回合可能在两者之间开始并完成，原生运行冲突只保护仍在运行的情况。本地防重约束侧车自己的发送，服务端没有对上一轮、权限与投递的原子保证。用紧邻发送的复核、保守状态和少量隔离会话验收评估是否适合个人使用。若原生证据无法满足授权要求，保留观察或人工模式；达到此条件再评估最小补充。

现有通知合并、北京时间、已有本地日志替身保持可用。第三阶段通过 `notify.send_wechat` 复用现有 Hook 开关与 `send_wxpush`。使用额度中断、恢复和人工处置摘要，包含时间与必要的脱敏状态。通知结果不明时只处理通知状态，任务派发依据各自的证据。

## 新 fork（Antigravity 与 Codex 双 Provider）

单实例侧车同时观察官方 CloudCLI（`127.0.0.1:3001`）与新 fork（`127.0.0.1:3102`），统一覆盖三个无人值守自动续跑场景：官方 `3001` Codex（`default`、`acceptEdits`、`bypassPermissions`）、新 fork `3102` Codex（`default`、`acceptEdits`、`bypassPermissions`）与新 fork `3102` Antigravity（`default`、`acceptEdits`、`plan`、`bypassPermissions`）。fork 自己持有 JWT、HTTP/WS、游标和子状态目录，只订阅本入口自有前台 `chatRunRegistry` 运行（排除外部镜像运行 `canInterrupt: false`、后台引擎汇报 `reporting: true`、子代理与 `execution_tasks` 编排子任务）。针对两个 CloudCLI 入口同步 `~/.codex/sessions` 产生的“同一原生 Codex 线程 ID、不同网页 `app_id`”情况，侧车坚持“谁发起谁恢复”，明确区分“未启用跨入口协调、已确认对端无镜像（`absent`）、已取得对端规范网页会话基线（`present`，绑定对端自身规范 `app_id`）、应核验对端但当前无法取得可靠状态（`unverified`）”四类状态，并通过跨状态目录 `codex_dispatch.lock` 保证同一次失败最多续跑一次、共享同一 ChatGPT 账号的派发冷却；已核验 `present` 后若同一对端原规范网页 `app_id` 消失并被其他 `app_id` 替换则判定 `superseded`（`peer_session_replaced`），缺少可靠 `app_id` 的旧 `present` 基线保守转入 `needs_attention`（`peer_session_identity_unverified`）；当双入口协调启用但对端自入队前或等待中无法核验时，禁止落盘派发意图或发送续跑，走有界退避（`peer_session_state_unverified`）并在恢复连接后仅对本入口创建、无对端历史且符合 `sessionsDb.createSession` 被动镜像契约（`peer.app_id == provider_id` 且三项设置为空）的会话安全重建基线，其余无法证实连续性的情形一律转人工处理（`peer_baseline_unrecoverable`）；任一入口出现人工继续、取消、归档、删除、替换、模型/推理等级/权限模式变更或更新轮次时，立即停止原等待任务。`check` 与 `status` 独立报告三个场景的就绪状态、可派发任务数与任务级暂缓原因，在升级版 fork 上只有 Antigravity 与 Fork Codex 均就绪时整实例 `auto_ready` 才为 `true`。

fork 的运行列表提供运行 ID 及近期完成运行摘要供侧车按 `expectedRunId` 精确重放基线之后的快速失败轮次（支持有界跨轮询补收、断线按连续水位重连及重启去重），订阅同时核对该 ID、流代际与连续水位。fork Codex 续跑适配会话级单调递增 `seq` 回执，并在原生 rollout 中独立确认新轮次工作开始及原权限模式保持。侧车仅针对精确映射的 Antigravity 会话只读读取 agy 原生摘要索引、结构化 `conversations/<nativeId>.db` `steps` 错误元数据及用于模型和后继核对的紧凑 `transcript.jsonl`。

fork 后端使用正式 agy 获取只读额度，并按模型组（`gemini`、`3p`）独立核验双窗口与重置时间。额度请求在观察线程之外运行，实例变化会废弃仍在途的旧快照。Antigravity 使用独立实例内的模型组作为计量范围。人工用精确 app ID 和原生用户步号标记额度中断（或在开启 `structured_auto`、fork 暴露 `antigravityStructuredQuota`、fork 与侧车统一按无序集合交叉核验同轮原生 `CortexStepErrorMessage` 机器码一致为 `QUOTA_EXHAUSTED` 且对应模型组存在阻塞窗口时自动入队；不可自动重置的付费积分耗尽转人工处理；仅错误文案、冲突机器码或 WS 与原生不一致均拒绝自动入队并保留人工标记兜底）后，侧车按所属模型组的五小时及周窗口复查并调度。普通失败与瞬时流量 429 继续观察。

严格续聊沿用 fork 的 JWT WebSocket 和运行预留。fork 在服务端 SQLite 中记录每轮 ACP 实际执行的最小非敏感权限溯源（会话、原生步号、模型、权限模式、是否跳过权限及撤销标记），在发出 ACP prompt 前核对原生会话、当前用户步号、空闲状态、服务端权限溯源并等待确切模型和模式设置成功；无限制续跑通过独立的服务端严格溯源校验授权，不伪装交互连接，不放宽 HTTP Agent API 或定时任务。侧车先落盘单次发送意图，分开验证 fork 接纳、原生新轮次模型与新轮次实际执行权限。断线后只对账。直接在另一个入口操作同一原生会话仍有竞争窗口。

侧车保存本机观察到的 fork 安装和 agy 代际。严格能力缺失、运行中 fork 文件变动或实例身份变化时暂停派发，已保存的任务和发送意图保留。生产的绑定、候选任务和对账均沿用原状态。
