# cloud-batch-job

ops-pilot 云端实测第 7 种：定时批处理形态。真正的工作不在请求里完成，
而是调度线程每 30s 跑一轮结算批处理（cron-like），每轮把 20 条合成
订单结算进 SQLite 并记录 run 历史（状态/条数/耗时）；两次运行之间
进程空闲，HTTP 前门只负责观测，也可手动触发一轮。源码公开在本仓库，
供 OpsPilot 测试批处理形态的诊断：API 还活着、批任务按调度静默失败时，
能否从 run 历史、连续失败数、last_success 新鲜度与 batch 堆栈定位，
而不是误判为服务不可达。

## 形态

- 语言：Python 标准库（零第三方依赖），单文件 `app.py`
- 调度：启动后约 5s 首跑，之后每 30s 一轮；重叠触发跳过并计数
- 故障：`fault/on` 后批任务下游「账本连接池耗尽」，每轮 run FAILED、
  多行堆栈进日志、`batch_consecutive_failures` 上涨、
  `batch_last_success_timestamp_seconds` 变陈旧，`/health` 503 且
  components 显示 api/scheduler UP、batch DOWN
- 恢复语义：`fault/off` 本身不立刻清 health，要等下一轮成功 run
  （等调度或 `POST /api/runs/trigger` 手动触发）才回 200

## 端点

| 路径 | 鉴权 | 说明 |
|---|---|---|
| `GET /health` | 无 | 健康检查，最近一轮 FAILED 时 503（含 components/last_run） |
| `GET /metrics` | 无 | Prometheus 指标：`fault_enabled`、`batch_runs_total`、`batch_failures_total`、`batch_consecutive_failures`、`batch_records_processed_total`、`batch_last_success_timestamp_seconds`、`batch_running` |
| `GET /api/orders` | 无 | 最近结算订单（最近 20） |
| `GET /api/runs` | 无 | 最近 batch run 历史（最近 20） |
| `GET /api/schedule` | 无 | 调度间隔/下轮倒计时/最近 run |
| `POST /api/runs/trigger` | `X-Test-Token` | 手动触发一轮，同步返回 run 结果 |
| `GET /fault/on` / `GET /fault/off` | `X-Test-Token` | 注入/恢复批任务故障 |
| `GET /logs` | `X-Test-Token` | 最近日志（含 batch 多行堆栈） |

## 令牌

`TEST_TOKEN` 经 systemd `EnvironmentFile` 注入，不写进源码或本仓库。
无令牌或令牌错误访问受保护端点返回 401。
