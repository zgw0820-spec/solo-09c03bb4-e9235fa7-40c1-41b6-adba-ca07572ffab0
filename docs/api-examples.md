# 制品校验接管演示：请求记录

以下请求全部面向 `http://localhost:8000`。每一步都给出可直接粘贴的
`curl` 命令；输出为实测节选（耗时、生成的任务/报告 ID 随运行而变）。
文中 `<pid>` 代表实际打印的进程号，`<task_id>` / `<report_id>` 同理。
本次实测在没有 Docker 引擎的环境里直接运行同一份代码（`uvicorn`），
容器编排文件见 `docker-compose.yml`。

---

## 0. 启动

```bash
docker compose up --build -d
curl -s localhost:8000/status | jq -c '{mode, worker_pid: .worker.pid}'
# {"mode":"running","worker_pid":<pid>}
```

## 1. 正常校验（真实 SHA-256）

清单由服务启动时生成，摘要由子进程计算后回传。

```bash
curl -s localhost:8000/artifacts | jq -c '.artifacts[] | {name,kind,sha256}'
# {"name":"sample-alpha.bin","kind":"file","sha256":"cb6041c7...647e19"}
# {"name":"sample-beta.bin","kind":"file","sha256":"2f7374e9...6b0a13f"}
# {"name":"ping.txt","kind":"file","sha256":"23b8be76...f92e072c1"}
# {"name":"stall.fifo","kind":"blocking_fifo","sha256":null}
# {"name":"deaf-hold","kind":"deaf_fixture","sha256":null}

curl -s -X POST localhost:8000/tasks \
  -H 'content-type: application/json' \
  -d '{"artifact":"sample-alpha.bin"}' | jq -c .task_id
curl -s localhost:8000/tasks/<task_id> | jq -c '{status, result}'
# {"status":"succeeded","result":{"sha256":"cb6041c7...647e19",
#  "expected_sha256":"cb6041c7...647e19","match":true,"bytes":102418,"elapsed_ms":1}}
```

API 侧独立重算（旁证，不走子进程）：

```bash
curl -s -X POST localhost:8000/artifacts/sample-beta.bin/rehash | jq -c .
# {"name":"sample-beta.bin","sha256":"2f7374e9...6b0a13f","manifest_sha256":"2f...","match":true}
```

摘要不符时任务状态是 `mismatch`：

```bash
curl -s -X POST localhost:8000/tasks -H 'content-type: application/json' \
  -d '{"artifact":"sample-beta.bin","expected_sha256":"'$(printf '0%.0s' {1..64})'"}'
```

## 2. 触发卡住（两条演示路径）

### 2a. 阻塞在命名管道 open()，最多线程堆栈可取

```bash
curl -s -X POST localhost:8000/admin/stall \
  -H 'content-type: application/json' -d '{"mode":"fifo"}'
# {"mode":"fifo","task_id":"task-...","worker_pid":<pid>,"dispatched":true,"task_status":"running"}
```

### 2b. 工作进程屏蔽 SIGUSR1，取栈必然超时

```bash
curl -s -X POST localhost:8000/admin/stall \
  -H 'content-type: application/json' -d '{"mode":"deaf"}'
# {"mode":"deaf","task_id":"task-...","worker_pid":<pid>,"dispatched":true,"task_status":"running"}
```

### 2c. 取栈延迟到 3 s 之后（迟到内容不写入报告）

```bash
curl -s -X POST localhost:8000/admin/stall \
  -H 'content-type: application/json' \
  -d '{"mode":"slow_stack","stack_delay_ms":3000}'
```

## 3. 发起接管

```bash
curl -s -X POST localhost:8000/takeover \
  -H 'content-type: application/json' \
  -d '{"capture_timeout_s":5,"note":"demo: fifo stall"}' | jq .
```

关键字段：

```json
{
  "outcome": "resumed",
  "capture": {"status": "complete", "waited_ms": 50, "signal": "SIGUSR1", ...},
  "duration": {"from_takeover_to_resume_ms": 56, "from_takeover_to_resume_s": 0.06, ...},
  "old_worker": {"pid": <old_pid>},
  "standby_worker": {"pid": <new_pid>, "ready_confirmed": true},
  "checks": {"old_process_exited": true, "standby_ready": true, "resume_allowed": true},
  "dispatch": {"rejected_task_requests": 0,
               "aborted_inflight": {"task_id": "task-...", "worker_pid": <old_pid>}}
}
```

栈内容摘录（`capture.stack_text`，同时写入 `data/reports/stack-<report_id>.txt`）：

```text
Current thread 0x... (most recent call first):
  File "/workspace/worker/verifier_worker.py", line 60 in _dump_stacks
  File "/workspace/worker/verifier_worker.py", line 72 in _on_sigusr1
  File "/workspace/worker/verifier_worker.py", line 87 in _sha256_file
  File "/workspace/worker/verifier_worker.py", line 123 in _handle
```

报告：`GET /reports/{report_id}`（JSON）与
`GET /reports/{report_id}/markdown`（正文含代码块或失败原因）。

## 4. 接管期间派单被拒

接管进行中（取栈未完成）提交任务：

```bash
curl -s -X POST localhost:8000/admin/stall \
  -H 'content-type: application/json' -d '{"mode":"deaf"}'
curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8000/takeover \
  -H 'content-type: application/json' -d '{"capture_timeout_s":6}' &
sleep 1
curl -s -X POST localhost:8000/tasks -H 'content-type: application/json' \
  -d '{"artifact":"ping.txt"}' | jq -c .detail
# {"error":"dispatch_halted","message":"dispatch is stopped: mode=takeover"}
# 同一请求的 HTTP 状态码为 409

## 5. 向替身派单

```bash
curl -s localhost:8000/status | jq -c '{mode, pid: .worker.pid, standby}'
curl -s -X POST localhost:8000/tasks -H 'content-type: application/json' \
  -d '{"artifact":"sample-alpha.bin"}' | jq -c .task_id
curl -s localhost:8000/tasks/<task_id> | jq -c '{status, worker_pid, result}'
# {"status":"succeeded","worker_pid":<new_pid>,"result":{"match":true,...}}
```

`worker_pid` 与接管报告里的 `standby_worker.pid` 一致，即证明由替身接单。

## 6. 取栈超时（deaf / slow_stack）

```bash
# 2b 之后
curl -s -X POST localhost:8000/takeover \
  -H 'content-type: application/json' -d '{"capture_timeout_s":2}' | jq -c \
  '{outcome, capture: {status: .capture.status, waited_ms: .capture.waited_ms,
   late: .capture.late_dump_detected, late_bytes: .capture.late_dump_bytes},
   resume_ms: .duration.from_takeover_to_resume_ms}'
# {"outcome":"resumed","capture":{"status":"timed_out","waited_ms":2005,
#  "late":true,"late_bytes":832},"resume_ms":2088}
```

报告正文对该场景写明：

```text
- Stack capture: `timed_out` after 2005 ms (timeout 2.0 s)
- Capture failure reason: no complete stack dump within 2.0s ...
- Late dump detected (832 bytes) and discarded; its content is NOT included in this report.

## Thread stacks
Not available: ...
```

迟到文件被隔离在 `data/stacks/<report_id>.late-a.stack`，报告 JSON 中
`STACK BEGIN` 出现 0 次。

## 7. 收尾

```bash
docker compose down -v
```
