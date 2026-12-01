# 第一阶段开源实现审查

2026-12-01 阅读七个指定仓库的实际实现及许可证，覆盖入口、适配器、错误与重置解析、投递、状态存储和重试。以下为静态源码结论。参考仓库中的命令与凭据处理方案均未执行。

## 七个参考项目

### agent-auto-resume · MIT

- 通过 `chokidar` 追踪 Codex、Claude、Antigravity 会话日志。提供绝对时间、相对延迟及 `retry_after` 解析。Codex 有宽泛的 429 正则，日志游标在内存中，并以 Provider 为单位进行短时间去抖，可能压掉同一个 Provider 的第二个中断会话。 [日志读取](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/core/transcript-watcher.ts#L16-L76) · [时间解析](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/core/time-parser.ts#L1-L148)
- 守护进程读取 JSON、按刷新时间加缓冲调度、限制尝试次数，并支持 tmux/启动子进程。JSON 直接写入，启动子进程可提前判为成功，缺少恢复前的独立额度复查。Codex 走 `--last`，Claude 走 `--continue`，Antigravity 的帮助探测可回退到最近会话或普通 CLI。可参考时间格式的解析用例。 [守护进程](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/core/daemon.ts#L55-L143) · [JSON 状态](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/core/session-store.ts#L98-L174) · [Codex](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/providers/codex.ts#L10-L74) · [Claude](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/providers/claude.ts#L9-L53) · [Antigravity](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/src/providers/antigravity.ts#L13-L113) · [MIT 许可](https://github.com/yuga-hashimoto/agent-auto-resume/blob/main/LICENSE)

### agent-rewake · Apache-2.0

- 按最后一轮 Codex rollout 提取结构化用量耗尽信号、额度桶和后续人工执行的信息，排除部分账单和积分情形。通过 App Server 读取额度，考虑两个窗口；用于续跑的 `codex queue` 针对确切会话，返回的是进入队列的确认。Claude、Gemini、Antigravity 各有独立的检测或精确恢复入口。缺失或不支持的额度响应在部分路径可能继续投递。 [Codex rollout](https://github.com/codizelabs/agent-rewake/blob/develop/src/hosts/codex/rollout.ts#L188-L247) · [App Server 与 CLI 投递](https://github.com/codizelabs/agent-rewake/blob/develop/src/hosts/codex/cli.ts#L46-L199) · [会话前置检查](https://github.com/codizelabs/agent-rewake/blob/develop/src/hosts/codex/adapter.ts#L51-L130)
- 按任务原子写 JSON，使用锁、去重键、有限退避以及对“正在发送”的重启核对。有正向记录时确认已发送，无法判定时转人工。部署采用平台计时器及登录 sweep。复用价值最高的是持久领取、有限退避和发送结果核对这三段逻辑，CloudCLI 投递仍需独立实现。 [JSON 持久化](https://github.com/codizelabs/agent-rewake/blob/develop/src/core/store.ts#L208-L235) · [重试策略](https://github.com/codizelabs/agent-rewake/blob/develop/src/core/resume.ts#L104-L122) · [发送中断核对](https://github.com/codizelabs/agent-rewake/blob/develop/src/timers/fire.ts#L660-L714) · [Apache-2.0 许可](https://github.com/codizelabs/agent-rewake/blob/develop/LICENSE)

### clanker-usage · MIT

- 额度查询工具。统一快照支持多窗口、模型桶、账户范围、缓存和新鲜度，区分可用、新鲜、陈旧及不可用等结果。Codex 先尝试 App Server，另有直接读凭据并调用服务端的后备路径。Claude 实现会读或刷新 OAuth，Gemini 和 Antigravity 使用产品内部额度接口。该工具没有任务续跑和投递调度。 [快照与缓存](https://github.com/wakamex/clanker-usage/blob/main/src/clanker_usage/cli.py#L38-L121) · [Codex 额度](https://github.com/wakamex/clanker-usage/blob/main/src/clanker_usage/providers/codex.py#L95-L247) · [Claude](https://github.com/wakamex/clanker-usage/blob/main/src/clanker_usage/providers/claude.py#L140-L229) · [Gemini](https://github.com/wakamex/clanker-usage/blob/main/src/clanker_usage/providers/gemini.py#L158-L199) · [Antigravity](https://github.com/wakamex/clanker-usage/blob/main/src/clanker_usage/providers/agy.py#L147-L191) · [MIT 许可](https://github.com/wakamex/clanker-usage/blob/main/LICENSE)
- 可直接参考窗口与数据新鲜度的字段组织，也可评估摘用纯解析逻辑。凭据流与内部端点依赖属于另一层，由官方接口与本机认证边界决定。

### codex-auto-resume-watchdog · MIT

- Python 单任务看门狗以原子替换写状态，从 rollout 和错误文本识别额度中断，通过 App Server 复查，再用明确 UUID 与目录调用 `codex exec … resume`。首次可自动选择最新 rollout。主要在 Windows 验证。 [状态写入](https://github.com/201224tlx-sketch/codex-auto-resume-watchdog/blob/main/codex_auto_resume.py#L83-L153) · [会话启动](https://github.com/201224tlx-sketch/codex-auto-resume-watchdog/blob/main/codex_auto_resume.py#L1006-L1040)
- 只检查主窗口，主窗口缺失可走可用分支。过期重置、反复出现的未知数据、没有跨进程发送状态核对等情况不可直接沿用。可参考小型 stdio RPC 和原子文件写入，恢复由 CloudCLI 接管。 [额度读数](https://github.com/201224tlx-sketch/codex-auto-resume-watchdog/blob/main/codex_auto_resume.py#L688-L790) · [等待与复查](https://github.com/201224tlx-sketch/codex-auto-resume-watchdog/blob/main/codex_auto_resume.py#L874-L999) · [MIT 许可](https://github.com/201224tlx-sketch/codex-auto-resume-watchdog/blob/main/LICENSE)

### codex-autoresume · MIT

- 通过自有 App Server 桥接捕获线程的失败回合。将 `usageLimitExceeded` 作为明确证据，收到普通 `rateLimitExceeded` 时另外检查账户。检查阻塞桶的最晚重置时间和最新失败回合，复核目录、线程和权限。调用恢复前持久领取，防止崩溃后重放。可参考纯函数的额度判定和认领顺序。它运行在自己的进程和本地桥接下。 [桥接](https://github.com/ShageeshanT/codex-autoresume/blob/main/src/adapters/bridge.ts#L26-L42) · [失败分类](https://github.com/ShageeshanT/codex-autoresume/blob/main/src/core/supervisor.ts#L90-L135) · [恢复前复核](https://github.com/ShageeshanT/codex-autoresume/blob/main/src/core/supervisor.ts#L148-L175) · [多桶判定](https://github.com/ShageeshanT/codex-autoresume/blob/main/src/core/limits.ts#L11-L48) · [MIT 许可](https://github.com/ShageeshanT/codex-autoresume/blob/main/LICENSE)

### Codex-Guardian · 无复用许可

- Windows 优先。结合本地 SQLite 和 rollout 定位会话与结构化错误，使用 `codex exec --json … -C … resume <thread>`，启动前核对原目录和线程。返回 ID 存在时在命令结束后再检查。README 明确没有授予开源许可。保留为设计参考，复制或分发代码须另获许可。 [错误识别](https://github.com/Panda-of-Axin/Codex-Guardian/blob/main/Codex-Guardian-GitHub-Ready-v0.2.0/codex_guardian.py#L535-L655) · [会话映射与命令](https://github.com/Panda-of-Axin/Codex-Guardian/blob/main/Codex-Guardian-GitHub-Ready-v0.2.0/codex_guardian.py#L728-L790) · [许可说明](https://github.com/Panda-of-Axin/Codex-Guardian/blob/main/README.md#L248-L250)

### pi-keep-going · MIT

- Pi 进程内扩展通过分支记录、按会话租约和 `sendUserMessage` 派发后续消息。会话再次打开时恢复待办，跨进程唤醒需要外部机制。部分额度路径直接处理 OAuth。Codex 只取主窗口，Claude 只取五小时窗口，Gemini 路径取最早桶重置。可参考会话作用域和租约。 [会话与租约](https://github.com/ohlulu/pi-keep-going/blob/main/src/index.ts#L154-L225) · [发送顺序](https://github.com/ohlulu/pi-keep-going/blob/main/src/scheduler.ts#L98-L127) · [Codex 窗口](https://github.com/ohlulu/pi-keep-going/blob/main/src/limits/codex.ts#L40-L58) · [Gemini 窗口](https://github.com/ohlulu/pi-keep-going/blob/main/src/limits/gemini.ts#L5-L30) · [MIT 许可](https://github.com/ohlulu/pi-keep-going/blob/main/LICENSE)

## 拟复用范围

1. **优先借鉴** Rewake 的领取及发送结果核对、clanker-usage 的额度模型，以及 codex-autoresume 的结构化终止分类和多桶复核。三者均有具体源码，可以小范围复用或独立实现。
2. **待选的代码复用** 为 watchdog 的 stdio 请求循环和原子写入、clanker-usage 的纯字段归一化、codex-autoresume 的多窗口判定。摘用前逐段检查其错误默认值、信号单位和适用版本。第一阶段只审查了代码。
3. **分发要求** MIT 部分保留版权及许可文字。Apache-2.0 部分按第 4 条保留许可与适用声明，修改文件标明改动，适用时随分发附上 NOTICE。将实际复用的文件与许可一同记录即可。CloudCLI 自身的源码贡献或复制另按其仓库许可审查。 [CloudCLI 许可](https://github.com/siteboon/claudecodeui/blob/v1.37.11/LICENSE)
