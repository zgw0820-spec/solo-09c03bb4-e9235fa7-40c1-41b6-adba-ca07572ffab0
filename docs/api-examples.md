# 制品校验接管演示：请求记录

以下请求全部面向 `http://localhost:8000`。每一步都给出可直接粘贴的
`curl` 命令；输出为实测节选（耗时、生成的任务/报告 ID 随运行而变）。
文中 `<pid>` 代表实际打印的进程号，`<task_id>` / `<report_id>` 同理。
服务用 `docker compose up --build -d` 启动（见文末第 8 节的两种验收脚本，
含报告目录不可写时的替身接单验证）。

---

## 0. 启动

```bash
docker compose up --build -d
curl -s localhost:8000/status | jq -c '{mode, worker_pid: .worker.pid, report_writes}'
# {"mode":"running","worker_pid":<pid>,"report_writes":{"writing":0,"ready":0,"failed":0}}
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

接管在“旧进程已退出且替身就绪”后立即恢复派单并返回，**不等待报告落盘**。
响应同时给出接单结果与报告编号，报告在后台异步写入：

```bash
curl -s -X POST localhost:8000/takeover \
  -H 'content-type: application/json' \
  -d '{"capture_timeout_s":5,"note":"demo: fifo stall"}' | jq .
```

关键字段：

```json
{
  "report_id": "20261204T065333170860-1c12e5",
  "outcome": "resumed",
  "dispatch_outcome": "resumed",
  "accepting_tasks": true,
  "capture": {"status": "complete", "waited_ms": 50, "signal": "SIGUSR1", ...},
  "duration": {"from_takeover_to_resume_ms": 56, "from_takeover_to_resume_s": 0.06, ...},
  "old_worker": {"pid": <old_pid>},
  "standby_worker": {"pid": <new_pid>, "ready_confirmed": true},
  "checks": {"old_process_exited": true, "standby_ready": true, "resume_allowed": true},
  "dispatch": {"rejected_task_requests": 0,
               "aborted_inflight": {"task_id": "task-...", "worker_pid": <old_pid>}},
  "report_write": {"report_id": "...", "status": "writing", "error": null, "files": []}
}
```

`accepting_tasks` / `dispatch_outcome` 即接单结果；`report_id` 用于查询该份
报告。报告写入是后台任务，写完（或失败）后可按编号查询状态：

```bash
# 单份报告的写入状态（writing / ready / failed + 失败原因 + 已生成文件）
curl -s localhost:8000/report-writes/<report_id> | jq .
# 全部报告写入状态
curl -s localhost:8000/report-writes | jq .
```

只有 JSON、Markdown（以及取栈成功时的独立栈文件）**全部原子发布完成**后，
该报告才能从 `GET /reports` 列表和 `GET /reports/{id}` 详情查到；写入中的
报告在这两个接口不可见，但始终能在 `/report-writes/{id}` 查到状态。写入
失败时 `status=failed` 且 `error` 给出原因（如 `PermissionError`），不会
产生半截文件，也不会把接管接口变成 500。

栈内容摘录（`capture.stack_text`，写入完成后同时在
`data/reports/stack-<report_id>.txt` 可读）：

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

---

## 8. 验收脚本（Docker Compose）

以下两段可直接粘贴。容器内服务以非 root 用户（uid 65534）运行，报告目录
`/app/data/reports` 属于该用户，因此把权限改成 `0500` 即可稳定制造“报告
无法写入”，再改回 `0700` 恢复。

### 8a. 正常接管：返回接单结果与报告编号，三份文件齐备，替身接单

```bash
docker compose up --build -d
sleep 8
B=http://localhost:8000

# 1) 制造卡住
curl -s -X POST $B/admin/stall -H 'content-type: application/json' \
  -d '{"mode":"fifo"}' | jq -c '{worker_pid, dispatched}'

# 2) 接管：响应即含接单结果和报告编号
TAKEN=$(curl -s -X POST $B/takeover -H 'content-type: application/json' \
  -d '{"capture_timeout_s":5}')
echo "$TAKEN" | jq -c '{report_id, dispatch_outcome, accepting_tasks,
  old: .old_worker.pid, standby: .standby_worker.pid, checks}'
RID=$(echo "$TAKEN" | jq -r .report_id)

# 3) 轮询报告写入状态，直到 ready
for i in $(seq 1 50); do
  W=$(curl -s $B/report-writes/$RID)
  [ "$(echo "$W" | jq -r .status)" != writing ] && break
  sleep 0.2
done
echo "$W" | jq .

# 4) 列表/详情可查；JSON、Markdown、独立栈文件齐备
curl -s $B/reports | jq -c ".reports[] | select(.report_id==\"$RID\")"
curl -s -o /dev/null -w "detail json -> %{http_code}\n" $B/reports/$RID
curl -s -o /dev/null -w "markdown    -> %{http_code}\n" $B/reports/$RID/markdown
docker compose exec -T supervisor sh -c 'ls -l /app/data/reports | grep '"$RID"

# 5) 替身接单：任务由 standby_worker.pid 完成
NEWPID=$(echo "$TAKEN" | jq -r .standby_worker.pid)
T=$(curl -s -X POST $B/tasks -H 'content-type: application/json' \
  -d '{"artifact":"ping.txt"}' | jq -r .task_id)
for i in $(seq 1 50); do
  S=$(curl -s $B/tasks/$T | jq -r .status)
  { [ "$S" != queued ] && [ "$S" != running ]; } && break
  sleep 0.1
done
curl -s $B/tasks/$T | jq -c '{status, worker_pid, expected_pid: '"$NEWPID"'}'
```

### 8b. 报告目录不可写：接管仍 200、替身照常接单、失败原因可按编号查询

```bash
B=http://localhost:8000

# 0) 先留一份可读的旧报告
curl -s -X POST $B/admin/stall -H 'content-type: application/json' \
  -d '{"mode":"fifo"}' >/dev/null
OLD=$(curl -s -X POST $B/takeover -H 'content-type: application/json' \
  -d '{"capture_timeout_s":2}' | jq -r .report_id)
for i in $(seq 1 50); do
  [ "$(curl -s $B/report-writes/$OLD | jq -r .status)" = ready ] && break
  sleep 0.2
done

# 1) 让报告目录不可写
docker compose exec -T supervisor sh -c 'chmod 0500 /app/data/reports'

# 2) 再次接管：不再返回 500，接单结果仍是 resumed / accepting_tasks=true
curl -s -X POST $B/admin/stall -H 'content-type: application/json' \
  -d '{"mode":"fifo"}' >/dev/null
RESP=$(curl -s -w '\n%{http_code}' -X POST $B/takeover \
  -H 'content-type: application/json' -d '{"capture_timeout_s":2}')
echo "http status: $(echo "$RESP" | tail -1)"
BODY=$(echo "$RESP" | sed '$d')
echo "$BODY" | jq -c '{report_id, dispatch_outcome, accepting_tasks,
  standby: .standby_worker.pid, checks}'
RID=$(echo "$BODY" | jq -r .report_id)
sleep 0.5

# 3) 按编号查到 failed 和具体写入原因
curl -s $B/report-writes/$RID | jq -c '{status, error}'

# 4) 失败报告不进列表/详情；旧报告照常可读
curl -s -o /dev/null -w "new detail -> %{http_code} (expect 404)\n" $B/reports/$RID
curl -s -o /dev/null -w "old detail -> %{http_code} (expect 200)\n" $B/reports/$OLD

# 5) 派单没有被拖住：替身正常接单
NEWPID=$(echo "$BODY" | jq -r .standby_worker.pid)
T=$(curl -s -X POST $B/tasks -H 'content-type: application/json' \
  -d '{"artifact":"ping.txt"}' | jq -r .task_id)
for i in $(seq 1 50); do
  S=$(curl -s $B/tasks/$T | jq -r .status)
  { [ "$S" != queued ] && [ "$S" != running ]; } && break
  sleep 0.1
done
curl -s $B/tasks/$T | jq -c '{status, worker_pid, expected_pid: '"$NEWPID"'}'
curl -s $B/status | jq -c '{mode, report_writes}'

# 6) 恢复权限（不影响已记录的失败状态）
docker compose exec -T supervisor sh -c 'chmod 0700 /app/data/reports'
```

