# 第三阶段 Codex 自动恢复验收

## 原生接口和隔离验收

采用 CloudCLI 1.37.11 的 JWT WebSocket `chat.send`。它以 app ID 查找原 Provider 线程和项目，接受显式模型、推理强度及权限。该环境的 Agent API 需要独立 API Key，且其 Codex 权限表缺少 `default`。因此第三阶段只保留 WebSocket 发送路径。 CloudCLI、PM2 和现有微信 Hook 的安装或配置均由原系统管理。

在现有 CloudCLIAutoResume 项目只建立了一个隔离会话 `AutoResume-Test-01`。首轮做了低成本的上下文标记测试。随后通过临时状态及仅供该会话的合成失败证据走真实调度器。取得一次真实只读额度快照后，调度器持久化发送意图，通过 CloudCLI 实际恢复一次。隔离验证使用临时计量替身，生产绑定规则没有放宽。

- 收到原生接纳时状态为 `accepted`。在原 rollout 的直接后继确认了准确的恢复消息与真实模型输出后，状态才变为 `resumed`。
- 原 app ID、Provider UUID、项目路径、`gpt-6.1-terra`、`low` 推理档位、`acceptEdits` 均保持一致。两轮的实际权限元数据一致，包括 `workspace-write`、`never` 审批策略和文件系统权限配置。新轮次正确回复旧轮的短标记。
- CloudCLI 网页使用的历史接口在同一会话取得 2 条用户记录及 2 条助手记录。两个助手回复的隔离标记均核对正确。验收未新增其他会话。
- 单次恢复验收进程含额度探针约 **5.77 秒**，用户态和系统态 CPU 各约 **0.63 / 0.64 秒**，峰值 RSS **162,848 KiB**，含临时 Codex App Server 子进程。临时等待队列在测试结束后移除。保留这一个隔离会话供宿主绑定核验。

真实续跑由合成额度事件触发。本轮未观测自然的 5 小时、周或模型桶耗尽与恢复。

## 认证与计量范围

JWT 通过真实原生发现、发送及历史查询。真实 App Server 的额度响应包含可与探针认证文件对应的工作区，计划和 `codex` 桶也相符。已将生产 CloudCLI 的活动 app ID 精确关联到 rollout，创建者账号和用户、`model_provider=openai`、模型和额度桶均取得同源证据。创建者信息描述线程创建身份。当前沙箱看不到实际 PM2 宿主 Codex 子进程，仍无法验证实际运行的认证覆盖项。本轮绑定命令返回 `unverified local_runtime_evidence_unavailable`，**生产计量范围保持未绑定**。

宿主验证只检查指定活动隔离会话的子进程、认证来源、实际工作区和计划、模型及额度桶。绑定范围限定到已验证的项目和模型。CloudCLI 进程重建、运行配置、模型路径、账户或计费范围变更会使相应绑定失效。当前宿主绑定仅针对已观测的 `codex` 桶，模型专项桶逻辑有模拟验收，新增实际桶需要补证。

首次 SSH 尝试返回 `unverified exact_foreground_codex_run_required`。隔离会话实际执行了 `sleep 15` 并正常结束。首条可用的额度记录距该轮结束约 1.4 秒。旧核验器在读取该记录后还要求额度查询完成时原子进程仍在运行，后续发现会话空闲时也会覆盖此前的诊断，因此无法追溯首次尝试的具体失败点。

修复后，核验器在轮次运行时采集精确的子进程和轮次证据，并允许在同一轮正常结束后确认额度桶。保存前再次核对会话、轮次、服务进程和配置。9 项绑定测试通过，已用实际结束的隔离轮次只读确认 `codex` 桶。宿主进程与额度探针的完整绑定仍待重新执行下方命令验证。

下一步以 `research` 通过 SSH 启动一次核验。将隔离会话的 app ID 传给 `--app-id`，保持 `AutoResume-Test-01` 使用原设定。

```bash
cd ~/workspace/projects/CloudCLIAutoResume
.venv/bin/python -m cloudcli_autoresume.providers.binding --service-pid "$(pm2 pid cloudcli-ui)" --app-id '<隔离会话 app ID>' --wait-seconds 60 --write
```

命令等待时，在这一个隔离会话发送“执行一次 `sleep 15` 后只回复 `BINDING-CHECK`，不要修改文件或访问网络”，以便采集活进程证据。命令只输出固定核验结论。验证通过输出 `verified codex_chatgpt_workspace_plan_model_bucket saved`，并写入仓库外的 `0600` 文件。已有绑定需要重新验证时，先由操作者移走旧文件。完成后告知结果即可。

## 本地回归和微信

本地回归使用 `.venv/bin/python -m unittest discover -s tests -v`，**69 项通过，0 项失败**。覆盖多窗口和模型桶、真实重置时刻、临期限流、内部重试、取消、认证和网络异常、原生冲突、发送不明、重启确认、通知合并及故障隔离。原生传输、rollout 读取与宿主绑定分别委托三名子 Agent 实现，结果已整合并经主 Agent 验收。请求的子 Agent 档位为 Sol / medium，实际执行档位未独立核验。

使用 `notify-test` 向现有 Go-WXPush 发送一次明确标记的测试消息。接口返回已接收，消息用北京时间显示。正常观察只写日志，明确启用的恢复模式使用现有开关和合并通知。消息接纳由服务端返回，微信客户端的设备确认不在本次检测范围内。

## 运行边界及开发同步

默认模式为 `observe`。恢复需要非空的准确 app ID 列表、项目和模型匹配的私有绑定、已验证的模型桶及失败轮次。使用现有 JSON 状态和进程锁。WebSocket 预检之后仍可能插入一个快速人工回合，或有操作改变 Provider 映射。服务器只在原生运行冲突时拒绝。侧车会在发送前再核对最后轮次和绑定。消息发出后，未知结果按观察间隔对账，到确认期限时转人工，不再次投递。事件缺口超出定向 rollout 读取或证据不明确时留给人工。

本阶段基线在 GitAutomation 授权的 `dev/phase-3-resume` 分支同步，远端状态以交付的 `--verify` 回执为准。 [GitHub 开发分支](https://github.com/DyeDye-diyung/CloudCLIAutoResume/tree/dev/phase-3-resume)

第四阶段在宿主计量核验通过后，先填一个实际允许列表和模型桶，用现有 PM2 进行最小前台等效启动及停机验收，再观察自然额度中断。验证状态恢复和真实通知后再做正式发布与全局能力登记。
