# 第二阶段实现报告

交付的是可运行的只读 MVP。真实 Codex App Server 已返回账户的 5 小时和周额度。本地模拟跑通了会话观察、额度识别、持久化等待、复查、候选、模拟认领与通知。

## 已实现

| 模块 | 实现 |
| --- | --- |
| CLI 与配置 | `run --mode observe\|dry-run`、`run --once`、`status [--json]`、`cancel`、`check [--quota]`。配置、凭据与状态分离，入口拒绝生产派发模式。 |
| CloudCLI | GET 用户身份、分页项目与会话、正在运行会话、详情、Provider ID 及 Codex 保存设置。可选 Agent GET 交叉核对。WS 仅订阅现有运行，处理序号、重连、重复和缺口。项目列表显式跳过同步。游标绑定 CloudCLI URL 和已认证用户。 |
| Provider | 通用能力、作用域、窗口、快照和结构化失败数据模型。Codex 适配器解析多个桶和窗口、用量、真实重置时刻及显式普通额度可用性。身份不明、部分或过期数据、限流、认证和账单异常有独立状态。 |
| 调度 | 仅以完整且可信的失败轮次触发等待。共享账号计量范围的任务共用读数。按阻塞窗口联合判断，按真实时间复查，异常使用有限退避。核对双 ID、项目路径、后台任务、轮次、模型和权限等条件。 |
| 持久化 | 同目录原子写 JSON、文件和目录同步、跨进程锁。保存发现数量、事件游标、队列、额度分组、快照、候选、模拟执行业务状态和通知。终态按配置保留。 |
| 通知 | 同一额度组及延迟窗口合并事件。记录预计时间变化、模拟恢复及需人工处理，摘要默认北京时间。故障按预算处理。本阶段用本地日志或测试替身。已有 `send_wxpush` 作为未来接入点。 |

## 运行与复用

安装与管理命令见 [README](README.md)。运行环境使用独立 Python 3.12 venv。生产 CloudCLI/PM2 配置、Codex 全局配置、CloudCLI 数据库及现有微信 Hook 均由原系统管理。本阶段的实际验证用临时目录和本机回环接口。

参考了 `agent-rewake` 的认领和中断核对、`clanker-usage` 的额度快照及 `codex-autoresume` 的多窗口判定。仓库以独立 Python 实现交付，未复制这些项目的源码。第三方运行依赖为 `websockets`，随常规包安装使用其 BSD 许可证。 Codex 与 CloudCLI 的程序及安装包均以现有运行环境提供。 [开源实现审查](PHASE_1_OPEN_SOURCE_REVIEW.md) · [websockets 许可](https://github.com/python-websockets/websockets/blob/main/LICENSE)

Codex 查询通过独立 App Server 的 stdio 发送 `initialize`、`initialized`、`account/read`（`refreshToken=false`）和 `account/rateLimits/read`。在临时目录通过密封内存文件传递所需访问认证，无可用刷新凭据。实测 npm 包的 JavaScript 启动器可能不继承该文件描述符，已改用它对应的原生二进制。调用有单一超时，退出清理探针和临时目录。日志、状态与诊断只输出必要的额度和脱敏字段。

## 真实验证与 Provider 状态

- **Codex / ChatGPT。** 本机真实只读读取通过。独立额度探针返回未绑定的快照。CloudCLI 1.37.11 的接口没有给出可证明两者账务范围相同的逐轮认证绑定。生产会话身份、具体模型桶的关联与真实额度耗尽待核验。
- **CloudCLI。** 已验证生产回环服务可响应及认证门槛。运行和检查得到 HTTP 401。当前环境未提供授权的 CloudCLI 用户 JWT，真实项目、会话元数据与其 WS 事件未观察。模拟服务已覆盖 HTTP 和 WS 接入以及缺口处理。
- **Claude Code、OpenCode、Cursor。** CloudCLI 注册的 Provider 可显示发现与部分运行状态。额度适配和有效参数留待实际验证。
- **Antigravity CLI、Gemini CLI。** 当前 CloudCLI 注册表无原生运行入口。未知 Provider 可出现在发现计数，额度与候选保持不支持。
- **模拟验收。** 使用合成身份、会话和额度，验证双窗及模型桶、按范围复用、原设置校验、重启、去重、模拟接纳和独立运行确认。相关数字、运行资源及真实接入缺口详见 [测试报告](PHASE_2_TEST_REPORT.md)。

三名子 Agent 分别实现 CloudCLI 客户端、Codex 适配器、状态和通知。主 Agent 整合代码与接口，增加身份绑定及配置校验，核对生产只读探测并执行回归。请求的子 Agent 设置为 `gpt-6.2-sol / medium`，实际执行模型和档位未独立核验。

## 第三阶段前置能力

1. **终止证据。** CloudCLI 应提供与明确 app 会话、Provider 线程和失败轮次绑定的结构化终止分类、真实运行设置与认证计量范围。现有 WS 序列仅能表示观察覆盖，无法证明丢失的终止事件。
2. **原子接纳。** CloudCLI 应在同一登记入口核对空闲、未取消、失败轮次和设置未变化，同时保证已有 Provider ID。当前 Agent API 提供并发 409，但缺少上一轮条件。Codex 权限必须明确且可复现。定时消息存在打断当前运行的行为。
3. **持久收据。** 以明确请求 ID 去重，返回发送接纳和实际运行证据。崩溃期间无法确认的派发进入核对。后续实测应使用明确授权的隔离会话。

本阶段代码止于只读观察和合成派发。正式 PM2 部署、生产恢复与微信投递留待后续验收。
