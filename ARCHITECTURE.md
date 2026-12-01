# CloudCLIAutoResume 架构

## 运行方式

`research` 用户运行一个 Python 侧车，通过回环地址访问现有 CloudCLI。Provider Adapter 保持可插拔。CloudCLI 客户端负责项目、会话及运行观察，Codex Adapter 负责结构化错误和真实额度。现有 `observe` / `dry-run` 路径只观察。第三阶段增加有范围的原生恢复，第四阶段再验收 PM2 常驻运行。

```text
cloudcli_autoresume/
  __main__.py   # login / run / check / status / cancel
  auth.py       # 交互登录和 CloudCLI 私有 JWT 文件
  cloudcli.py   # HTTP、WS、会话定位
  scheduler.py # 排队、到期复查和核对
  state.py     # JSON 和进程锁
  notify.py    # 通知合并和 Go-WXPush 适配
  providers/rollout.py  # 定向读失败和新轮次证据
  providers/binding.py  # 单账号宿主计量证据
  providers/
    base.py    # 统一事件、额度和能力
    codex.py   # Codex App Server 只读额度
```

默认 JWT 在 `~/.config/cloudcli-autoresume/cloudcli.jwt`，模式为 `0600`。使用 CloudCLI 登录与官方刷新响应头。状态位于 `~/.local/state/cloudcli-autoresume/state.json`，用 `flock` 和同目录原子替换保护。保留事件游标、未结任务、额度摘要、发送意图和通知状态。记录 app ID、Provider ID、项目路径及已确认的失败回合，省略凭据、对话正文和原始错误载荷。

## 观察与额度

1. 分页发现全部可见项目和会话，订阅已知活动运行。CloudCLI WS 只为活动运行提供有限重放。短任务可能在轮询之间结束，缺口保留为观察状态。
2. 额度分类优先使用已验证的结构化 Provider 错误。可针对同时满足 app ID、Provider UUID 和项目目录的单份 Codex rollout，从观察边界读取必要的轮次事件。确认轮次开始、结构化终止原因、取消及后续轮次。缺少可靠对应关系时停止在观察状态。常规文本、通用 Webhook 和裸 429 无法证明额度中断。
3. 每种 Provider 先验证 VPS 实际使用的一个账户。对 Codex 比对生产运行环境中的认证来源、认证方式、工作区/计量和模型桶与探针的一致性。验证完成后可配置一个本地账户范围。账户、认证方式、计费入口或模型桶变化时重新核对。现阶段独立快照处于未绑定状态。
4. 使用服务商给出的重置时间安排复查，同一计量范围合并查询。只有适用的所有窗口在新鲜快照中可用时才考虑恢复。未知数据和瞬时失败走有限退避，超出后进入人工处理。

## 第三阶段恢复路径

- CloudCLI 1.37.11 使用有 JWT 的原生 WebSocket `chat.send`，由服务器按 app ID 解析原 Provider 线程。侧车显式传模型、推理档位及权限模式。允许范围由 `resume_session_ids` 和计量绑定共同约束。
- 发送前读取最新轮次与活动状态，复核取消、人工接管、后台工作、归档、认证计量和设置。用现有进程锁把本侧车的同一失败回合去重并落盘发送意图。收到 `RUN_IN_PROGRESS` 时保留现有运行。结束后若人工已经接续，撤销本地任务。
- WebSocket 接纳与实际开始分开。只有对原线程、与本次发送对应的新回合提供明确运行证据才确认成功。发出后断线或重启时只核对事件和对应会话，仍不明确则暂停并通知。避免盲发第二次。
- **已知竞争窗口。** 安全预检与原生发送是两次操作。一次人工回合可能在两者之间开始并完成，原生运行冲突只保护仍在运行的情况。本地防重约束侧车自己的发送，服务端没有对上一轮、权限与投递的原子保证。用紧邻发送的复核、保守状态和少量隔离会话验收评估是否适合个人使用。若原生证据无法满足授权要求，保留观察或人工模式；达到此条件再评估最小补充。

现有通知合并、北京时间、已有本地日志替身保持可用。第三阶段通过 `notify.send_wechat` 复用现有 Hook 开关与 `send_wxpush`。使用额度中断、恢复和人工处置摘要，包含时间与必要的脱敏状态。通知结果不明时只处理通知状态，任务派发依据各自的证据。
