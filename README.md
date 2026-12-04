# 制品校验进程接管演示

FastAPI 服务管理一个长驻 Python 子进程来核对制品 SHA-256。演示三件事：

1. **卡住**：校验卡在命名管道 `open()`（或子进程对取栈信号无响应）。
2. **接管**：停派新任务 → 限时抓取旧进程真实线程堆栈 → 拿全/到时后才停旧进程
   → 确认旧进程已退出且替身就绪 → 立即恢复派单。
3. **报告**：接管响应只负责返回接单结果和报告编号；JSON、Markdown（及取栈
   成功时的独立栈文件）在**后台任务**里原子发布，写得慢或写失败都不拖住
   派单，也不会让 `/takeover` 返回 500。失败原因可按报告编号查询。

## 结构

```text
app/
  artifacts.py   样例制品生成 + 清单（名字 → SHA-256）
  settings.py    环境变量配置
  manager.py     子进程生命周期、派单、SIGUSR1 取栈、接管编排、报告
  main.py        FastAPI 路由
worker/
  verifier_worker.py  被管理的子进程（stdin/stdout 行式 JSON，SIGUSR1 取栈）
tests/
  test_service.py     真实子进程 + 真实信号 + 真实 FIFO 的端到端测试
docs/api-examples.md  触发卡住、接管、向替身派单的请求
```

## 运行

```bash
docker compose up --build -d
curl -s localhost:8000/healthz | jq .
```

不使用 Docker 时（Linux，需要 Python 3.11+）：

```bash
python3 -m pip install -r requirements.txt
DATA_DIR=$PWD/data uvicorn app.main:app --port 8000
```

测试：

```bash
python3 -m pip install pytest pytest-asyncio httpx
python3 -m pytest -q
```

## 接管时序（实现要点）

| 步骤 | 行为 | 关键约束 |
| --- | --- | --- |
| 1 | `mode` 同步翻成 `takeover`，设置 halt 事件 | 新任务立刻 409，已在跑的任务标记 `aborted_takeover`；此后不再派单 |
| 2 | 并发预启动替身 | 只“提前初始化”，不算可用 |
| 3 | 向旧进程发 `SIGUSR1`，最多等 `capture_timeout_s` | 等到 `STACK_BEGIN`+`STACK_END` 齐才算拿全 |
| 4 | 拿全或到时后，才 `SIGTERM` → `SIGKILL` 停旧进程 | 超时原因写入报告 |
| 5 | 到点后写入的暂存文件被移到隔离目录 | **迟到内容绝不写入报告**（`late_dump_detected` / `late_dump_bytes` 仅作为元数据） |
| 6 | 校验 `old_process_exited` 且 `standby_ready` 才恢复 | 任一不满足则 `mode=failed`，不恢复派单，报告列 `failure_reasons` |
| 7 | 恢复派单后立即返回接单结果与 `report_id`，报告交给后台任务写盘 | 报告 IO 不在接管关键路径：慢/失败都不阻塞派单，也不产生 500 |
| 8 | JSON + Markdown（+ 取栈成功时的 `stack-<id>.txt`）先写临时文件再整体改名发布 | 三份齐备后才进 `/reports` 列表与详情；写入中/失败仅能在 `/report-writes/{id}` 查到 |

堆栈来自 `faulthandler.dump_traceback(all_threads=True)`，在子进程的
`SIGUSR1` 处理器里 dump 到暂存文件并 `fsync`。父进程只认带结束标记的完整
文件；deaf 模式下信号被屏蔽，超时后子进程在退出阶段才写出 dump，该文件在
判断后、以及旧进程退出后再各隔离一次，报告里不会出现其内容。

## 接口

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | `/healthz`, `/status`, `/artifacts`, `/tasks`, `/reports` | 观测 |
| POST | `/tasks` | 派发校验任务（`artifact`、可选 `expected_sha256`、`timeout_s`） |
| GET | `/tasks/{id}` | 任务状态与结果 |
| POST | `/artifacts/{name}/rehash` | API 侧独立重算（旁证） |
| POST | `/admin/stall` | 触发卡住：`fifo` / `deaf` / `slow_stack` |
| POST | `/takeover` | 接管：返回接单结果（`dispatch_outcome`/`accepting_tasks`）与 `report_id`；报告后台写入 |
| POST | `/admin/standby` | 手动预启动替身 |
| GET | `/reports/{id}`、`/reports/{id}/markdown` | 已发布的接管报告（写入中/失败的报告不在此出现，返回 404） |
| GET | `/report-writes`、`/report-writes/{id}` | 各报告写入状态：`writing` / `ready` / `failed` 及失败原因、已生成文件 |

详细请求与实测输出见 `docs/api-examples.md`。

## 关键配置

| 环境变量 | 默认 | 含义 |
| --- | --- | --- |
| `CAPTURE_TIMEOUT_S` | 5 | 取栈总时限（请求可用 `capture_timeout_s` 覆盖） |
| `TERMINATE_GRACE_S` | 3 | SIGTERM 到 SIGKILL 的等待 |
| `READY_TIMEOUT_S` / `PREINIT_TIMEOUT_S` | 10 | 子进程 handshake / 替身就绪上限 |
| `DEFAULT_TASK_TIMEOUT_S` | 15 | 单任务默认时限（`0`/省略表示不限） |
| `ARTIFACT_DIR` / `STACK_DIR` / `REPORT_DIR` | `data/…` | 落盘位置 |

## 已知边界

- `SIGUSR1` 依赖同机、同 uid 的进程信号投递；Docker 里 API 与子进程同容器共享
  PID 命名空间，符合这一前提。
- 若子进程完全屏蔽所有信号且不读 stdin，取栈只能以超时收场——这正是 deaf
  场景演示的失败路径（报告会如实记录，不会伪造堆栈）。
- 容器本身未做 CPU/内存限额；`slow_stack` 的 busy 线程仅用于让堆栈有内容可读。
- 报告目录不可写（权限/磁盘满）时，接管与派单不受影响：该报告在
  `/report-writes/{id}` 中为 `failed` 并带 `error` 原因，不进 `/reports`，
  也不留临时/半截文件；目录恢复后，**之后**的接管报告可正常写入（失败的
  那份不会自动补写，需重新接管生成新报告）。
- 报告写入为进程内后台任务：服务进程重启会丢失“写入中”的内存状态，重启后
  以磁盘上已原子发布的 JSON 为准，未发布完的临时文件不会被当成报告读取。
