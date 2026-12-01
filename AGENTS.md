# CloudCLIAutoResume

遵循 VPS 全局规则和本阶段授权。先读 `ARCHITECTURE.md` 与 `DEVELOPMENT_PLAN.md`。

- 默认使用 observe 或 dry-run。第三阶段的 resume 验收仅限明确授权的隔离会话。CloudCLI 观察使用原生 HTTP 和 WebSocket，恢复使用精确会话 ID。
- 用 Python 3.12 项目环境和 `python -m unittest discover -s tests -v`。本机集成验证使用临时状态目录和获授权接口。
- 凭据及会话正文排除在源码、fixtures、状态和日志之外。生产数据库、CloudCLI 安装、Codex 全局配置、PM2、Webhook 配置由原系统维护。
- 第三阶段先验收 CloudCLI 的原生恢复入口、精确原线程定位与权限保真。遇到人工接管、证据缺失或发送歧义时暂停。
