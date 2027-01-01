# CloudCLIAutoResume

面向 CloudCLI 的单实例 Python 侧车。全局发现现有和新增项目及会话，默认只读观察；启用 `auto` 并通过各入口宿主核验后，统一覆盖以下三个生产场景的额度耗尽无人值守自动续跑（均支持普通模式与 `bypassPermissions` 无限制模式）：

1. 官方 CloudCLI（`http://127.0.0.1:3001`）中的 Codex（支持 `default`、`acceptEdits` 与 `bypassPermissions`）。
2. 新 fork（`http://127.0.0.1:3102`，`v2.32.0+` 个人维护分支）中的 Codex（`codex app-server`，支持 `default`、`acceptEdits` 与 `bypassPermissions`）。
3. 新 fork（`http://127.0.0.1:3102`）中的 Antigravity（`structured_auto` 结构化机器码自动识别 + 人工标记兜底，支持 `default`、`acceptEdits`、`plan` 与 `bypassPermissions`）。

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

`check --quota` 做一次无推理的只读现场额度查询（`quota_source: live_query`；未加 `--quota` 时仅报告本地已缓存快照状态 `cached_state` 或 `none`）。`check` 自身始终只读（`check_mode: read_only`），同时通过 `configured_mode`、`daemon_active`、`daemon_mode` 和 `effective_mode` 区分配置文件静态默认值与当前常驻侧车实际生效的运行模式，并在服务刚重启时对健康检查进行短时有界重试。`run --once` 执行一轮并写入状态，适合诊断。`cancel` 取消本地任务。前台程序通过 Ctrl-C 或 SIGTERM 退出。退出后可用原配置重启。

默认读取 `~/.config/cloudcli-autoresume/config.json`。不存在时使用 [示例配置](config.example.json) 的默认值。`--config /path/config.json` 放在子命令前。状态文件默认在 `~/.local/state/cloudcli-autoresume/state.json`，目录要求归当前用户所有且权限为 `0700`。一个状态目录对应一个 CloudCLI URL 与登录用户。程序会检查已保存的观察游标是否属于正在使用的用户和 URL。

## CloudCLI 只读认证

通过 SSH 以 `research` 进入项目目录，交互登录一次。

```bash
cd ~/workspace/projects/CloudCLIAutoResume
.venv/bin/python -m cloudcli_autoresume login
.venv/bin/python -m cloudcli_autoresume check
```

登录命令向本机 `POST /api/auth/login` 发送 JSON 用户名和密码。密码由终端隐藏输入，返回的 JWT 直接保存到 `~/.config/cloudcli-autoresume/cloudcli.jwt`，权限为 `0600`。侧车自动读取此文件，已有私有 JWT 文件可用 `CLOUDCLI_USER_TOKEN_FILE` 指定。用户 JWT 用于项目、会话和 WS，Agent API key 用于 Agent 入口及可选的状态交叉核对，不代替用户 JWT。

CloudCLI 1.37.11 / 1.37.13 签发 7 天 JWT。认证请求越过半程时服务端可通过 `X-Refreshed-Token` 续期。侧车复用该响应头，更新下一次连接和私有文件。CloudCLI 也有需有效 JWT 的 `POST /api/auth/refresh`。已过期时重新执行 `login`，再重启观察进程。 [本机版本认证实现](https://github.com/siteboon/claudecodeui/blob/v1.37.11/server/modules/auth/auth.middleware.ts)

缺少有效 JWT 时独立额度观察仍可运行。CloudCLI 1.37.11 / 1.37.13 的归一化事件由已知 Provider UUID 的结构化 rollout 补证。失败轮次、权限或计量证据不足时，任务保留为 `observed` 或转入人工处理。

## 全局恢复与微信

`observe` 与 `dry-run` 只观察、查询额度和记录候选。`status --json` 的 `discovery` 与 `provider_summary` 分别显示发现统计和各 Provider 的绑定、额度、任务状态及原因。`auto` 对通过验证的 Codex 会话自动判断资格。第一次启动 `auto` 时记录边界，边界前的失败轮次只能观察。重启保留边界、有效等待队列及已发送任务的对账状态。

```bash
python -m cloudcli_autoresume run --mode observe --once
python -m cloudcli_autoresume run --mode dry-run --once
python -m cloudcli_autoresume status
python -m cloudcli_autoresume check --auto-ready
```

在 `auto` 模式下，原路径上的 Codex 可执行文件更新或已识别的本地设置变动后，侧车会自动复核实例绑定。项目受信任状态、默认模型和沙箱为此类本地设置。侧车使用 Codex 的只读额度接口检查原 ChatGPT 账号及计量范围，并核对 CloudCLI 选择的实际可执行文件。绑定保存成功后通过现有微信 webhook 通知一次。复核期间或证据不足时，侧车继续观察，原因可用 `status` 查看。配置变动后，只有重新核验完成后开始的轮次具备自动续跑资格。

首次绑定或变动超出自动复核范围时，选择 `AutoResume-Test-01` 按[第三阶段宿主采集步骤](PHASE3REPORT.md)重新核对，并在命令增加 `--instance`。宿主上可用 `python -m cloudcli_autoresume.providers.binding --promote-instance` 将仍有效的第三阶段绑定升级为实例绑定。新 fork（`3102`）中的 Codex 使用独立核验的 `~/.config/cloudcli-autoresume/fork-codex-binding.json`（核对 fork 进程干净环境、`codex-cli-path.js` 实际解析到的二进制、`cloudcli / vscode` 客户端身份及零 Token 消耗的只读额度 RPC，绝不直接复用未核验的官方绑定，也不回放绑定建立前的历史失败任务）。两个 CloudCLI 入口共享同一原生 Codex 线程但网页 `app_id` 不同时，严格遵守“从哪个入口发起就从哪个入口恢复”，明确区分未启用跨入口协调、已确认对端无镜像、已取得对端规范网页会话状态、应核验对端但暂无法取得可靠状态四类情形，并通过跨状态锁保证同一次失败最多自动续跑一次；对端规范网页 `app_id` 在等待或待派发前被删除替换时立即终止（`peer_session_replaced`），启用跨入口协调且缺少预存基线时仅对本入口创建的原生线程在确认无镜像或被动同步镜像（`peer.app_id == provider_id` 且三项设置均为空）下安全重建，对端创建线程或无法证实连续性时保守转人工处理（`peer_baseline_unrecoverable` / `peer_session_identity_unverified`）；任一入口发生人工继续、取消、归档、删除、替换、权限/模型/推理等级变更或更新轮次时自动停止原等待任务。Claude Code、OpenCode、Cursor 仅观测。

每个任务独立保存实际失败轮次的模型、推理等级、原权限（Codex 为 `default`、`acceptEdits`、`bypassPermissions`；Antigravity 为 `default`、`acceptEdits`、`plan`、`bypassPermissions`）及其它有效选项。仅当原始失败轮次有可信同轮原生或服务端执行证据证明其权限、等待期间未被切换或撤销权限且身份与设置完全匹配时，自动沿用原权限继续；禁止错误提权或悄悄降级重发。恢复前复核双 ID、路径、活动状态、原参数、计量和所有阻塞窗口，发送时明确指定原模型、推理等级和权限。项目或 Provider 映射由 CloudCLI 根据精确 app ID 解析。候选与实际恢复使用相同资格条件。模型不可用或参数缺失、变化、恢复后无法确认时，保留状态并提示人工。第三阶段隔离模式 `resume` 仍可通过 `resume_session_ids` 指定测试会话。`auto` 无需填写此项。

`resume_prompt` 可全局调整，程序附上单次请求号用于对账。`launch_interval` 默认 30 秒，同一账户按间隔启动恢复，并在下一次发送前重查额度。`confirmation_timeout` 默认 120 秒。原生接纳后仍需匹配原线程的新运行轮次及原运行设置。发送结果不明确时只对账，超时提示人工。原生接口的最终预检与发送之间仍有竞争窗口。

`auto` 和 `resume` 可通过 `wechat_enabled` 复用现有 Go-WXPush Hook。单条验证命令为 `python -m cloudcli_autoresume notify-test`。常规查询和普通会话结束无通知。

## AutoResearch Colab 任务完成后的原会话接续

本站在现有 PM2 单实例 `cloudcli-autoresume` 上启用三类科研接续，新安装默认关闭。3001 Codex、3102 Codex 与 3102 Antigravity 均验证了真实隔离会话的正常接续、异常诊断和暂停评估。训练与暂停由模拟平台产生，暂停验收只要求固定回复。

2027-01-01，3102 Antigravity 在生产环境完成两次串行真实 T4 技术验收。首次遇到预设的验证末批越界，原会话收到 `diagnose_failure`，局部修复、验证后关联重训一次并重新登记。第二次完成训练、Drive 归档和唯一导入，原会话收到 `continue_research`。两次原生启动均已确认，通知记录为 `sent`。这项 `validation` 验收不证明任意故障都能修复。两路 Codex 同等生产链、真实 GPU 的 `assess_pause` 和微信手机实收仍待自然观察。

**发起长任务。** 从侧车已观察的新轮次开始，在原主对话中直接提交或实际恢复整项任务。在 AutoResearch 项目目录用 `./bin/researchctl --root ROOT external-colab-watcher-service status` 检查当前执行环境。根可写和允许后台接管要分别确认。曾观察到 Codex 工作区可写但 PID 命名空间阻止接管。Antigravity 在普通沙箱用可写临时根完成隔离验收，在当次 `bypassPermissions` 下实证正式根写入和后台接管。日常按原权限核验，不要求统一提权。

确认 Watcher 或组协调器接管后，主 Agent 在同一原生用户轮次按原根登记单任务或整组。核对 `REGISTERED`、来源、目标、两项能力及请求号，保存交接，正常结束本轮，不轮询。`INLINE` 在当前轮处理。来源不明、未绑定或登记失败时保留原任务，提示在原对话人工核对。旧等待不补签，禁止为登记重投。

```bash
ctl=/home/research/workspace/projects/AutoResearch/bin/researchctl
root=/home/research/workspace/projects/AutoResearch/.autoresearch
"$ctl" --root "$root" external-colab-wake-register PROJECT --task-id TASK
"$ctl" --root "$root" external-colab-wake-register PROJECT --group-id GROUP
"$ctl" --root "$root" external-colab-wake-status PROJECT --request-id REQUEST_ID
```

本机私有配置的 `wake_entries` 已包含 `production_codex`、`fork_codex`、`fork_antigravity`，且 `antigravity_enabled=true`。Codex 接续需要双端网页认证，Antigravity 接续只在 3102 核对会话。科研接续不核对底层 Codex 或 Google 账号、计量绑定或剩余额度，不切换账号。同线程若有额度恢复任务则先等它结清。原有额度恢复仍独立检查绑定与窗口。若原生模型当前无法执行，请核对原会话后手动处理。`wake_roots` 仅填可信的绝对运行根，默认如上。主循环约每 45 秒在同一进程中读取各根的 `external-colab-wake-pending`，只读调用最长 5 秒。仅有新登记才需要对应的前台运行证据。请在发起轮次前启动观察。只开 fork 子命令不执行科研派发。

- `observe` 与 `dry-run` 只记录预览。`resume` 只允许 `resume_session_ids` 内的隔离会话，需先在同一临时状态目录观察原始轮次。科研隔离消息只要求回复 TEST 标记，不触发科研接续通知。`auto` 才用于正式派发。隔离验收应关闭测试配置的微信，禁止使用生产科研会话。
- `fork_antigravity` 由主对话在同一用户轮直接运行提交和登记命令，使用该轮可写的获准运行根。AutoResearch 从真实命令环境和原生 transcript 取得对话 ID 和用户步（含 0）。侧车匹配前台 run、网页会话、项目、登记时间及原生用户步，核验正常结束、模型、思考等级及实际权限，通过 `strictAntigravityResume` 派发。每轮新实验都需重新登记。若运行根只读、登记返回 `UNBOUND` 或无法确认原轮，不会猜测会话，请在原对话核对后手动继续。
- 三个入口都要求 AutoResearch 再次确认整项任务或实验组仍为 `REGISTERED`、`ready=true` 且符合下表。用户先行继续、取消或改变设置后，旧等待失效。
- Codex 要求前台运行、网页项目与会话、原生轮次、设置一致，原轮正常结束。官方简化的 `complete` 事件需同时核对完整前台事件流、原生同轮工作和正常结束记录。缺失运行、镜像或权限证据时暂停。两端人工接管或设置变化会终止原等待。原生发送前复查和服务器接纳之间仍存在竞争窗口。
- 主入口 `.venv/bin/python -B -m cloudcli_autoresume status --json` 的 `wake_poll` 显示上次轮询的模式、入口、运行根读取状态和预览。`scenarios.*.auto_ready` 只表示额度恢复就绪程度。`wake_poll.roots` 中对应根为 `ok` 且没有待办时属于正常空闲。`wakes` 按请求号显示 `waiting / ready / intent / confirmed / cancelled / unknown`。发送前持久化意图，断线或重启后只按固定消息和紧邻后继轮次对账。`confirmed` 表示新一轮已开始。若结果未知，先核对原会话与科研记录，禁止重复提交训练。同一原生轮次最多派发一次。
- 正式 `auto` 模式下启用 `wechat_enabled` 时，侧车通过现有 Go-WXPush 单独通知科研接续结果。确认开始时通知一次，超过 `confirmation_timeout` 仍未确认时提醒人工核对，后续确认可再通知成功。通知送达不明时不重发。观察、预演和隔离验收均不发科研微信。原有训练完成、额度和 Hooks 通知保持原规则。
- `cancel wake-…` 只取消侧车已发现且尚未派发的等待。也可用 `"$ctl" --root "$root" external-colab-wake-cancel PROJECT --request-id REQUEST_ID` 撤销科研登记。两种操作均不停止训练。科研侧不记录侧车派发结果。已确认的请求仍可能出现在科研端 pending，先按请求号对照 `wakes`，不为清空列表而取消。
- **关闭全部科研接续**。将私有配置中的 `wake_entries` 改回 `[]`，在获准的维护窗口按原模式重启现有 `cloudcli-autoresume` 单实例。保留状态文件、额度恢复和通知配置。关闭后仍需手动核对在途请求。

### Colab 异常诊断和保护性暂停评估接续（新安装默认关闭）

沿用 `colab-wake.v1` 和 `purpose=continue_research`。新登记通过 pending 发现。已持久化的等待在 pending 不可用或未列出时，可用单请求 status 取得最新决定。只有原发起轮正常结束、前台和原生证据一致，且发送前再次查询 status 核验通过，才向原入口派发。因此故障恢复路径须通过两次最新 status 核验。

| target_status | reason.code | wake_kind | 用途 |
| --- | --- | --- | --- |
| COMPLETE | RESEARCH_READY | continue_research（旧响应可省略） | 核对结果后继续科研 |
| NEEDS_AGENT | AGENT_DIAGNOSIS_READY | diagnose_failure（必填） | 仅诊断，须新登记含 `diagnosis_capable=true` 且已开启诊断 |
| PAUSED | PAUSE_ASSESSMENT_READY | assess_pause | 仅评估，须双能力、允许的系统原因和有效诊断开关 |

双能力要求新交接登记和侧车首次发现时均有布尔 `diagnosis_capable=true` 和 `pause_assessment_capable=true`，派发前再次核验。旧登记不补签。09 版登记继续支持原有正常与诊断路径。等待阶段不把类型或原因绑定为登记身份。只有 AutoResearch 证实系统保护、释放和账本结清，且当前 `pause_cause` 为 `MAX_GENERATIONS`、`LIFECYCLE_FINALIZE` 或 `PLATFORM_RETRIES_EXHAUSTED` 时才可评估。用户暂停、取消、替代、失效、未绑定、`INLINE` 和未知组合均不派发。发送前原因、类型、身份或有效性变化时放弃本次发送。意图保存 `wake_kind`、`template_version` 和隔离模式，确认时使用发送时的模板。历史意图两字段都缺失时沿用旧原文。已发送后即使类型变化、开关关闭或程序重启，也只对账。

`WAITING`、`RELEASE_UNCONFIRMED`、结算待定、缺失、不匹配或未知时保留候选等待。Watcher 或组协调器负责异常、暂停和资源告警。侧车区分已开始科研接续、异常诊断和暂停评估，未确认或无法派发时提示核对。合格暂停持续缺证、派发持续受阻达 `confirmation_timeout` 时复查后按请求和通知类别提醒一次。明确缺失的 Codex 网页会话立即提示。用户主动接管、取消时静默。收到提醒后，先在原根核对 `external-colab-wake-status` 和侧车 `status --json`。手动接续前用侧车 `cancel wake-…` 停止未派发等待。已发结果未知时先核对原生轮次，不补发、不重提。

原 Agent 按 autoresearch Skill 核实归属、审批、算力限制及修复次数，负责处置通知。计算已完成时先救回归档或导入。仅获准的课题内部问题可最小修复并验证。自动修复申请算力须带 `--repair-of RID --root-cause CAUSE`。同根因最多一次，整链最多两次，任务更严限制优先。保留已完成的成员，新接管后同轮重新登记。共享故障、责任不明、缺审批或到限时保留证据，停止新增计算并微信通知。暂停评估须核对首次 `finalize_decision` 和实际停止原因、恢复点、原任务上限和账本。禁止自动续训、修复、换 ID 重投或扩大授权、预算、代数、截止与协议。上限为 1 且已达时停下通知用户。无新依据不重复评估或登记。另行获准处置后按新交接替代或取消旧等待，新请求须重新取得本轮前台证据。侧车不读科研日志正文、不修改科研事件、不分配算力。

**故障与回执**。聚合查询失败、部分不可用或未列出已知等待时，先处理各根正常返回的登记，再按上次游标每根每轮最多选两个已知等待查 status。派发前仍须再查 status，不使用缓存就绪。两条查询持续不可用达到 `confirmation_timeout` 后，在下一次轮到该请求时中性提醒一次，能确认取消、替代或人工接管则静默。未曾发现的登记需等 pending 恢复。每次只读调用仍限 5 秒。

科研 Codex 回执从已保存的原 turn ID 在有界 rollout 中找紧邻后继，第三轮出现不影响已有工作证据。缺失、超界或最先是人工输入均不跨轮匹配。Antigravity 比对完整请求及标记，只接受原文或已知 USER_REQUEST 包装，可带一个原生 ADDITIONAL_METADATA 尾块。引用、额外文字和不同请求号不算成功。保留原生执行设置核验。额度恢复继续使用原匹配逻辑。

**离线复现**。在开发副本根目录运行。测试使用临时根、模拟平台、模拟网关与通知。第一条经真实侧车 main、配置解析和进程锁启动一次隔离轮询，使用相邻开发版的真实 pending、status 子进程。第二条覆盖两份 wake 测试模块，`AUTORESEARCH_TEST_DIR` 只供测试夹具使用。

```bash
PYTHONPATH=tests .venv/bin/python -B -m unittest -v test_autoresearch_wake.WakeTest.test_dev_wake_pause
AUTORESEARCH_TEST_DIR="$PWD/../AutoResearch-dev" .venv/bin/python -B -m unittest discover -s tests -p 'test_*wake.py' -v
```

**另行授权后的真实 TEST 操作**。以下命令会连接原生入口，离线测试不执行。普通 `resume` 不启动内置 fork 观察线程，单独 `--instance antigravity` 只观察自身且不运行 WakePoll。使用主进程的 `--dev-wake` 连续模式，一次启动覆盖两端。它固定使用当前源码相邻的 `AutoResearch-dev/bin/researchctl`，不接收请求提供的路径。CLI 缺失、不可执行或指向别处时拒绝启动。该选项不允许 auto、服务日志模式或独立 fork 入口。正式 auto 保持生产路径。

1. 另建专用 TEST 会话并核对准确网页 app ID、双端认证、模型权限及 3102 严格能力。每次验收仅列出本次允许的会话。使用新临时状态及独立可写运行根，确保生产侧车未配置此根。先将 `TEST_WORKSPACE` 设为两个隔离开发副本的共同父目录，并在同一终端设置相应 ID 环境变量，以下示例覆盖三个入口。使用经核准的模拟平台，关闭其通知和 AutoResearch 测试通知，侧车微信在临时配置内关闭。

```bash
cd "${TEST_WORKSPACE:?}/CloudCLIAutoResume-dev"
: "${OFFICIAL_TEST_ID:?}" "${FORK_CODEX_TEST_ID:?}" "${FORK_AGY_TEST_ID:?}"
case "$OFFICIAL_TEST_ID$FORK_CODEX_TEST_ID$FORK_AGY_TEST_ID" in *[!A-Za-z0-9_-]*) exit 1;; esac
work=$(mktemp -d)
mkdir -m 700 "$work/state" "$work/rt"
printf '临时验收目录 %s\n' "$work"
cat > "$work/test.json" <<EOF
{"state_dir":"$work/state","wake_roots":["$work/rt"],"antigravity_enabled":true,
 "wechat_enabled":false,"wake_entries":["production_codex","fork_codex","fork_antigravity"],
 "resume_session_ids":["$OFFICIAL_TEST_ID","$FORK_CODEX_TEST_ID","$FORK_AGY_TEST_ID"]}
EOF
AUTORESEARCH_COLAB_DIAGNOSIS_WAKE=1 .venv/bin/python -B -m cloudcli_autoresume \
  --config "$work/test.json" run --mode resume --dev-wake
```

2. 保持前台运行，不加 `--once`。主进程持有临时主锁并唯一派发 TEST，内置 fork 线程以 observe 持有同一状态根下的 antigravity 子锁，观察 3102 Codex 和 Antigravity。隔离入口关闭额度派发。不要另起观察器或指向生产状态。另一个终端用同一配置的 `status --json` 及 `status --instance antigravity --json` 确认双端已开始观察、轮询 CLI 与根正确。确认观察就绪后在三个 TEST 入口分别开始新的前台轮次，在同轮使用开发版模拟提交和登记，统一设置诊断开关并使用上述临时 rt。核对登记来源、前台 run、原生 turn 或用户步及正常结束记录。
3. 隔离验收另获授权后，使用配套模拟平台产生符合条件的保护性暂停。核对同一请求仅向原会话派发一次、紧邻原生后继轮次及侧车 `confirmed`，并单独核对模型实际回复 `PAUSE_ASSESSMENT_TEST_OK`。隔离模板禁止调用工具和输出任务状态标记，只验证接续。不得人工插入继续消息或切为 auto。3001 查临时主状态，3102 查临时子状态的 `wake_runs`。
4. 核对未决意图后用 Ctrl-C 退出，确认主锁和子锁均已释放。存在未知回执时保留临时状态，原配置重启只对账。确认结清后按授权清理专属临时目录，不处理生产状态或服务。

**本站启用与回退**

1. 保留原状态，先更新并按原模式重启现有单实例侧车，再发布兼容的 AutoResearch CLI、执行入口和 Skill。核对正常等待和在途意图。09 旧侧车会把新 `PAUSED` 永久取消，禁止先升级科研端。09 已启用的部署沿用下述配置，无需重复写入。
2. 在 `~/.config/cloudcli-autoresume/config.json` 设置 `"wake_diagnosis_enabled": true`，仅用于 `auto`。在维护窗口执行 `pm2 restart cloudcli-autoresume`，沿用已保存的 auto 模式，不传入当前终端环境。核对新的 `wake_poll.diagnosis_enabled`、三个入口和正式根。
3. 再将正式根绝对路径写入 `~/.config/autoresearch/colab-diagnosis-root`，用独立的 `external-colab-wake-pending` 查看 `data.diagnosis_enabled`。仅启用后的新交接适用。两端分别读取本机配置，日常命令无需设置变量。显式 `AUTORESEARCH_COLAB_DIAGNOSIS_WAKE` 优先，只有 `1` 开启，侧车的显式环境会由 pending 和 status 子进程继承。

**撤回扩展，保留正常科研接续**。本站将侧车配置的 `wake_diagnosis_enabled` 改为 false，在安全窗口重启该实例，排除环境覆盖并确认新轮询已停发诊断和暂停评估。保留 `wake_entries`、状态、认证和额度恢复配置。核对 `intent/unknown`，再移走科研端的 `colab-diagnosis-root` 文件。故障回退保留全部等待。仅在另获授权放弃某项等待时执行 `external-colab-wake-cancel`。重新启用前核对尚未撤销的诊断和暂停评估等待。保留新版事件读取及模板对账代码，避免旧版本误读新增事件或在途消息。两种扩展共用开关。仅停某项暂停评估可按授权取消该请求。需全局保留诊断而撤回暂停时，先停止新暂停能力签发并保留兼容读取，处理存量等待和意图后才能撤回侧车暂停分支。不可直接降级到 09 或删除侧车状态。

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

## 新 fork（Antigravity 与 Fork Codex）观察与自动续跑

同一个 PM2 侧车观察 fork `127.0.0.1:3102`。fork 使用独立 JWT、游标和 `<state_dir>/antigravity/`，同时观察该入口自有的前台 Antigravity 运行与前台 Codex 运行（忽略无 `runId` / `canInterrupt: false` 的外部镜像运行、`reporting: true` 后台汇报及 `execution_tasks` 编排子任务）。`check` 与 `status` 均包含 `scenarios` 字段，独立列出 `production_codex`、`fork_codex`、`fork_antigravity` 三个场景的就绪状态、无限制模式支持与阻塞原因；在 `v2.32.0+` fork 上，`check --instance antigravity --auto-ready` 要求 Antigravity 与 Fork Codex 均就绪才会判定整实例 `auto_ready: true`。Antigravity 使用已核验实例内的模型组计量，服务不采集或比较 Google 账号标识。更换 agy 登录前请取消或处理旧等待任务。

在 fork 中确认中断确由额度造成，然后依次核对和标记原轮次：

```bash
cd /home/research/workspace/projects/CloudCLIAutoResume
.venv/bin/python -B -m cloudcli_autoresume check --instance antigravity --session-id <网页会话ID>
.venv/bin/python -B -m cloudcli_autoresume mark-antigravity-quota <网页会话ID> --native-step <native_user_step>
.venv/bin/python -B -m cloudcli_autoresume status --instance antigravity
```

标记命令复查项目、双 ID、原生步骤、模型、推理等级、权限和空闲状态。模型组通过标识匹配到 Gemini 或第三方的五小时及周窗口。窗口缺失、模型组不明或重置值缺失时，相关任务无法派发。普通错误、裸 429 和没有人工标记的轮次继续观察。取消等待使用 `cancel <任务ID> --instance antigravity`。

`dry-run` 可演练队列与额度判定。隔离 `resume` 只允许 `resume_session_ids` 中的会话。严格接口经过核验后，`auto` 可派发人工标记的任务。发出后断线时只查原生对账，结果不明转人工。fork 接纳与原生开始分开记录。原生确认要求立即后继的输入标记和实际模型一致。一个原生会话应始终由同一入口推进。

`check --instance antigravity --quota` 使用 fork 宿主的官方只读额度命令，并按模型组（`gemini`、`3p`）独立核验五小时与周窗口及有效 `resetTime`；单个模型组缺失重置时间不会拖垮另一独立完整模型组。有任一模型组的两个窗口清楚可读时，`verified_meters` 显示该组；当额度不可核验时 `auto_ready` 保持 `false`。`check --instance antigravity --session-id <网页会话ID>` 在满足标记条件时直接给出可复制执行的 `mark_command`。默认中断策略 `antigravity_interruption_policy` 为 `operator_attested`（人工标记）；应用下方结构化额度补丁后可设为 `structured_auto`，由 fork 与侧车统一按无序集合校核 `agy` 原生 SQLite 轨迹库 `CortexStepErrorMessage` 中的结构化机器码（仅当同轮机器码一致为 `QUOTA_EXHAUSTED` 且对应模型组存在已耗尽窗口时自动入队；`INSUFFICIENT_G1_CREDITS_BALANCE` / `PREPAID_BALANCE_EXHAUSTED` 付费积分耗尽直接转人工处理；瞬时限流 429、仅有系统错误文案、多个冲突错误码或 WS 与原生证据不一致均不自动入队，并保留明确诊断与人工标记兜底），经 WebSocket 实时流及支持跨轮询有界补收的短轮次 `expectedRunId` 重放传回侧车。`check` 与 `status` 同时显示配置策略 `interruption_policy`、实际生效策略 `effective_interruption_policy`、`structured_quota_ready` 及 `structured_quota_version`。 [Google Antigravity 额度文档](https://antigravity.google/docs/cli/commands/usage/)

### fork 严格续聊、无限制权限溯源与结构化额度中断支持

自 fork `v2.32.0` 个人维护分支（`DyeDye-diyung/cloudcli` `custom/antigravity`）起，严格续聊、无限制权限溯源（`antigravity-turn-provenance`）与 `antigravityStructuredQuota: 2` 结构化机器码识别已内置于 TypeScript 源码层，侧车对 `v2.32.0` 及后续 `2.x` 同主版本定制构建自动校验编译模块与 `/health` 能力位，同时保留对历史 `v2.29.1` 补丁版的向后回退兼容。

历史 fork 2.29.1 的普通发送可能在模型设置失败时沿用旧模型，`agy` 原生日志未记录轮次是否携带 `--dangerously-skip-permissions`，且原版 `createCompleteMessage` 未向侧车透传结构化额度终止码。仓库保留针对 2.29.1 的按序演进补丁归档：
- 基础严格续聊补丁：`deploy/antigravity-strict-resume-2.29.1.patch`（`/health` 暴露 `antigravityStrictResume: 1`）。
- 严格无限制续聊与轮次溯源增量补丁：`deploy/antigravity-strict-unrestricted-resume-2.29.1.patch`（`/health` 暴露 `antigravityStrictUnrestrictedResume: 1`，在服务端 SQLite 记录单轮最小非敏感权限溯源与撤销标记，不放宽 HTTP Agent API 或定时任务）。
- 结构化额度中断识别增量补丁：`deploy/antigravity-structured-quota-2.29.1.patch`（基于已应用上一增量补丁的 fork 2.29.1，`/health` 暴露 `antigravityStructuredQuota: 1`，打通 `CortexStepErrorMessage` → `createCompleteMessage` 与消息契约 → WebSocket 实时流及短轮次 `expectedRunId` 重放）。
- 结构化机器码一致性与冲突阻断增量补丁：`deploy/antigravity-structured-quota-strict-codes-2.29.1.patch`（基于已应用前序补丁的 fork 2.29.1，`/health` 暴露 `antigravityStructuredQuota: 2`，移除系统错误文案回退并按无序机器码集合拦截冲突错误码）。

对已上线 `antigravityStructuredQuota: 1` 的实例，在无活跃 Antigravity 对话的空闲维护窗口执行以下最短命令升级至 `antigravityStructuredQuota: 2`（含预检、`/health` 有界就绪等待与验收）：

```bash
cd /home/research/workspace/projects/CloudCLIAutoResume
fork_app=/home/research/services/cloudcli-antigravity/app
strict_patch="$PWD/deploy/antigravity-structured-quota-strict-codes-2.29.1.patch"
patch --batch --forward --fuzz=0 --dry-run -p1 -d "$fork_app" -i "$strict_patch" &&
patch --batch --forward --fuzz=0 -p1 -d "$fork_app" -i "$strict_patch" &&
pm2 restart cloudcli-antigravity &&
for _ in $(seq 1 30); do
  curl --noproxy 127.0.0.1 -fsS http://127.0.0.1:3102/health 2>/dev/null | grep -q '"antigravityStructuredQuota":2' && break
  sleep 0.5
done &&
curl --noproxy 127.0.0.1 -fsS http://127.0.0.1:3102/health | grep -q '"antigravityStructuredQuota":2' &&
.venv/bin/python -c '
import json, pathlib
p = pathlib.Path("~/.config/cloudcli-autoresume/config.json").expanduser()
cfg = json.loads(p.read_text(encoding="utf-8"))
if cfg.get("antigravity_interruption_policy") != "structured_auto":
    cfg["antigravity_interruption_policy"] = "structured_auto"
    p.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
' &&
pm2 restart ecosystem.config.cjs --only cloudcli-autoresume --env auto --update-env &&
pm2 save &&
.venv/bin/python -B -m cloudcli_autoresume check --instance antigravity --quota --auto-ready
```

预期见到 `fork_runtime: verified`、`strict_resume_ready: true`、`strict_unrestricted_ready: true`、`structured_quota_ready: true`、`structured_quota_version: 2`、`effective_interruption_policy: structured_auto`、`effective_mode: auto`、`auto_ready: true` 和可读的模型组。补丁不能预检时停止，并核对当前 fork 版本。可在空闲维护窗口按逆序执行 `patch --batch --fuzz=0 -R -p1 -d "$fork_app" -i "$strict_patch" && pm2 restart cloudcli-antigravity` 独立回滚该增量补丁。

### 专用会话隔离验收

先在专用测试会话核对现有 app ID 和 `native_user_step`。在临时状态目录设置 `resume_session_ids` 为该 app ID，关闭微信，并将 `resume_prompt` 设为只回答短标记、不调用工具的提示。以下命令只在专用会话、临时状态下演练模拟额度中断：

```bash
.venv/bin/python -B -m cloudcli_autoresume --config <临时配置> mark-antigravity-quota <网页会话ID> --native-step <步号>
.venv/bin/python -B -m cloudcli_autoresume --config <临时配置> run --instance antigravity --mode resume --once
.venv/bin/python -B -m cloudcli_autoresume --config <临时配置> run --instance antigravity --mode resume --once
.venv/bin/python -B -m cloudcli_autoresume --config <临时配置> status --instance antigravity
```

第一轮尝试接纳，后续只处理已保存的发送意图。看到 `resumed` 即已核对同一原生线程的实际开始。测试过程中无需重复标记。

2026 年 12 月 7 日，已在 fork 2.29.1 和 agy 1.5.25 上通过实机隔离验收。2026 年 12 月 15 日，在 CloudCLI 1.37.13 + Codex 0.177.4 及补丁后 fork 2.29.1 + agy 1.5.31 的隔离实机环境中，分别通过 `acceptEdits` 与 `bypassPermissions` 双模式全链路验收（含首轮 `step 0`、重启保持、单次发送、原线程模型与执行权限确认 `resumed / native_run_confirmed`）。2026 年 12 月 16 日，在隔离实机修补版 fork 2.29.1 + Python 侧车双进程环境中完成 `structured_auto` 无需人工标记的 `acceptEdits` / `bypassPermissions` 结构化额度中断自动入队与续跑确认验收，并补齐 Codex `>8 MiB` 超长轮次有界流式定位回归。注意 Codex 0.177.4 的 `codex exec resume` 继承线程创建时的原生沙箱策略：原以 `bypassPermissions` 创建的线程可自动按 `danger-full-access` 续跑；中途将普通线程的网页权限切换为 `bypassPermissions` 时因原生沙箱仍为 `workspace-write`，侧车会按权限不匹配拦截并转人工处理，避免静默降权或虚假无限制确认。隔离状态已清理，真实自然额度耗尽留待正常使用时观察。

隔离通过后，用 `pm2 restart ecosystem.config.cjs --only cloudcli-autoresume --env auto` 更新现有侧车。检查生产仍为 `auto / connected / verified`，fork 显示 `auto_ready: true`。再用 `pm2 save` 保存现有开机清单。

[第四阶段报告](PHASE_4_REPORT.md) · [第三阶段报告](PHASE3REPORT.md) · [阶段 2.5 报告](PHASE_2_5_REPORT.md) · [第二阶段实现报告](PHASE_2_IMPLEMENTATION_REPORT.md) · [第二阶段测试报告](PHASE_2_TEST_REPORT.md) · [项目架构](ARCHITECTURE.md)
