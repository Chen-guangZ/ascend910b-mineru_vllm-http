# MinerU Dispatcher（Ascend NPU 版）

本项目用于把 PDF 解析任务分发到多张 NPU 卡：

- `dispatcher`（默认 `:8000`）负责接收任务、入库、调度、重试、状态对账。
- `adapter`（默认 `:31000+`）负责调用 `mineru.cli.common.do_parse(...)`。
- `mineru-openai-server`（默认 `:30000+`）作为 MinerU 后端。
- `PostgreSQL` 保存任务与 worker 状态。

---

## 1. 系统架构

核心链路：

1. 客户端调用 `POST /v1/tasks` 或 `POST /v1/tasks/upload`
2. dispatcher 写入 `tasks`（`pending`）
3. scheduler 选可用 worker，置为 `running`
4. dispatcher 调 adapter `POST /process`
5. adapter 调 `do_parse`（当前为子进程隔离执行）
6. dispatcher 更新 `succeeded/failed` 与 `result_path`

端口约定（默认）：

- MinerU：`30000,30001,30002,30003`
- Adapter：`31000,31001,31002,31003`
- Dispatcher：`8000`

---

## 2. 当前关键能力

### 2.1 内容去重（已实现）

去重键：

- `dedupe_key = sha256(file_sha256 + backend + options + version)`
- 存储字段：`tasks.dedupe_key`

命中规则：

- 命中 `succeeded` 且 `result_path` 存在：直接复用历史任务
- 命中 `running/pending`：直接返回已有任务，不重复跑
- `request_id` 幂等仍保留，优先于内容去重

### 2.2 状态对账（已实现）

- adapter 提供 `GET /task/status/{task_id}`
- scheduler 启动时会对数据库中 `running` 任务做一次对账
- scheduler 后台循环周期性对账，修复“服务重启后 running 卡死”

### 2.3 单卡串行调度（已实现）

- worker 选择条件含 `inflight=0`
- reconcile 周期会把 `workers.inflight` 与 `tasks.running` 同步，避免漂移

### 2.4 adapter 稳定性增强（已实现）

- 进程级诊断：`faulthandler`、`sys.excepthook`、`threading.excepthook`
- `start-all.sh` 对每个 adapter 使用守护脚本 `scripts/supervise-adapter.sh`
  - adapter 异常退出后自动拉起
  - 记录退出码/信号到 `logs/adapter_<port>.log`
- `do_parse` 改为子进程执行
  - 子进程崩溃不会带死 adapter 主进程
  - 当前任务会失败并写明确错误

### 2.5 输出目录拉平（已实现）

- 自动处理 `output/<task_id>/<task_id>/...` 双层嵌套
- 成功后统一结果目录为 `output/<task_id>/...`

---

## 3. 目录结构

- `app/main.py`：dispatcher API
- `app/scheduler.py`：调度、重试、健康检查、状态对账
- `app/worker_client.py`：dispatcher -> adapter 客户端
- `adapter/main.py`：adapter 入口（`do_parse` 子进程隔离）
- `scripts/init_db.sql`：建表 + 索引 + `dedupe_key`
- `scripts/supervise-adapter.sh`：adapter 守护拉起脚本
- `start-all.sh`：容器内一键启动 MinerU + Adapter
- `stop-all.sh`：容器内一键停止 MinerU + Adapter
- `upload-folder.py`：批量上传测试脚本

---

## 4. 环境要求

- Python 3.10+
- PostgreSQL 13+
- Linux Bash（容器内执行 `start-all.sh/stop-all.sh`）
- 可执行 `mineru-openai-server`
- adapter 环境可导入：
  - `from mineru.cli.common import do_parse, read_fn`

安装依赖：

```bash
pip install -r requierments.txt
```

---

## 5. 数据库初始化 / 增量更新

全量初始化：

```bash
psql -h 127.0.0.1 -p 5432 -U postgres -d my_db -f scripts/init_db.sql
```

仅补去重字段：

```sql
alter table if exists tasks
  add column if not exists dedupe_key text;

create index if not exists idx_tasks_dedupe_key
  on tasks(dedupe_key);
```

验证：

```sql
select column_name
from information_schema.columns
where table_name='tasks' and column_name='dedupe_key';
```

---

## 6. 配置说明（`config.yaml`）

`dispatcher`：

- `poll_interval_ms`：调度轮询间隔
- `max_retries`：失败重试次数上限
- `task_timeout_sec`：dispatcher 等待单次 `process` 的最长时长
- `http_timeout_sec`：dispatcher -> adapter HTTP 超时
- `cooldown_sec`：worker 失败后冷却时间
- `healthcheck_interval_sec`：健康检查周期
- `reconcile_interval_sec`：running 对账周期
- `reconcile_not_found_sec`：worker 查无该任务后，多久回队列
- `pending_timeout_sec`：pending 超时失败（`0` 表示关闭）

`workers`：

- 每个 worker 配置 `worker_id/base_url/device/weight`
- 例如 `npu1 -> http://127.0.0.1:31001`

---

## 7. 启动与停止

### 7.1 容器内：启动 MinerU + Adapter

```bash
chmod +x start-all.sh stop-all.sh
./start-all.sh
```

常用环境变量：

- `DEVICES_CSV`，默认 `0,1,2,3`
- `MINERU_BASE_PORT`，默认 `30000`
- `ADAPTER_BASE_PORT`，默认 `31000`
- `ENGINE`，默认 `vllm`
- `MEM_UTIL`，默认 `0.8`
- `MINERU_WARMUP_SEC`，默认 `2`
- `ADAPTER_RESTART_DELAY_SEC`，默认 `2`（adapter 守护重启间隔）

adapter 可选环境变量（传入 `start-all.sh` 前导出）：

- `ADAPTER_CHILD_TIMEOUT_SEC`，默认 `0`（0=不超时）
- `ADAPTER_PARSE_CONCURRENCY`，默认 `1`
- `MINERU_BACKEND`，默认 `vlm-http-client`
- `MINERU_P_LANG`，默认 `ch`
- `MINERU_DUMP_ORIG_PDF`，默认 `false`
- `MINERU_DRAW_LAYOUT_BBOX`，默认 `false`
- `MINERU_DUMP_MD`，默认 `true`

示例：

```bash
DEVICES_CSV=0,1 ADAPTER_CHILD_TIMEOUT_SEC=7200 ./start-all.sh
```

### 7.2 容器内：停止 MinerU + Adapter

```bash
./stop-all.sh
```

### 7.3 外部：启动 dispatcher（8000）

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

---

## 8. API 概览

dispatcher：

- `GET /health`
- `POST /v1/tasks`
- `POST /v1/tasks/upload`
- `GET /v1/tasks/{task_id}`
- `GET /v1/workers`

adapter：

- `GET /health`
- `GET /task/status/{task_id}`
- `POST /process`

---

## 9. 任务状态定义

- `pending`：等待调度
- `running`：已分配 worker
- `succeeded`：成功，`result_path` 可用
- `failed`：失败，`error_message` 可用

---

## 10. 常见问题（FAQ）

### 10.1 上传返回 200，但 `result_path` 为空

任务创建后会先返回 `pending/running`，结果还没落盘。请轮询：

```bash
curl http://127.0.0.1:8000/v1/tasks/<task_id>
```

### 10.2 `RemoteProtocolError: Server disconnected...`

常见原因：

- adapter 进程异常退出
- 网络连接被中断
- 进程被系统或外部脚本杀掉

当前版本已加：

- adapter 守护重启
- `do_parse` 子进程隔离

排查重点见第 11 节。

### 10.3 DB 里 `running` 卡住

先看对账配置和 worker 状态：

- `reconcile_interval_sec`
- `reconcile_not_found_sec`
- `GET /v1/workers`
- `GET /task/status/{task_id}`

---

## 11. 排障命令（推荐）

看总体日志：

```bash
ls -lah logs
```

看某个 adapter（例如 31001）：

```bash
tail -n 200 logs/adapter_31001.log
tail -n 200 logs/adapter_31001.fault.log
```

看守护重启证据（关键）：

```bash
grep -n "SUPERVISOR" logs/adapter_31001.log | tail -n 20
```

看 MinerU 后端：

```bash
tail -n 200 logs/mineru_30001.log
```

查 worker 健康：

```bash
curl http://127.0.0.1:8000/v1/workers
```

查近期任务状态：

```sql
select task_id,status,worker_id,retry_count,backend,result_path,error_message,updated_at
from tasks
order by updated_at desc
limit 100;
```

---

## 12. 版本建议

生产环境建议固定以下版本并做回归：

- Python
- mineru / mineru-openai-server
- onnxruntime / 推理依赖

如果出现非 Python 层崩溃（如 glibc/原生库 abort），优先依赖本项目现有的两层防护：

1. adapter 守护重启（保持端口可用）
2. `do_parse` 子进程隔离（限制故障影响范围）

