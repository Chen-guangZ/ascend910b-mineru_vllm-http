# MinerU Dispatcher 项目说明

本项目用于将 PDF 解析任务分发到多个 Adapter，再由 Adapter 调用 MinerU 后端执行解析。

## 1. 系统架构

- `app/main.py`：Dispatcher API（默认 `:8000`）
- `app/scheduler.py`：任务调度、重试、健康检查、状态对账
- `adapter/main.py`：Worker Adapter（默认 `:31000+`）
- `mineru-openai-server`：MinerU 后端（默认 `:30000+`）
- `PostgreSQL`：任务与 worker 状态存储

核心调用链：

1. 客户端调用 `/v1/tasks` 或 `/v1/tasks/upload`
2. Dispatcher 写入 `tasks` 表（`pending`）
3. Scheduler 选健康 worker，置为 `running`
4. Dispatcher 调用 Adapter `/process`
5. Adapter 调 `do_parse(...)`
6. Dispatcher 更新 `succeeded/failed`，并写 `result_path`

## 2. 当前关键能力

### 2.1 内容去重（已实现）

去重键：

- `file_sha256 + backend + options + version` 组合后再 `sha256`
- 存储字段：`tasks.dedupe_key`

命中规则：

- 命中 `succeeded` 且 `result_path` 有值：直接复用历史任务
- 命中 `running/pending`：直接返回已有任务，不重复处理
- `request_id` 幂等仍保留，优先于内容去重

### 2.2 backend 字段同步（已实现）

- 任务创建时不再固定 `pipeline`
- 优先级：`options.backend` > 请求 backend（非 `pipeline`）> `DEFAULT_TASK_BACKEND`（默认 `vlm-http-client`）
- 任务成功后，若 Adapter 回传 `meta.backend`，调度器会回写到 `tasks.backend`

### 2.3 重启后状态对账（已实现）

- Adapter 提供 `/task/status/{task_id}`
- Scheduler 启动时会扫描 DB 中 `running` 并对账
- 后台循环持续对账，避免 Dispatcher 重启后“running 卡死”

### 2.4 日志降噪（已实现）

- Adapter 启动参数默认 `--no-access-log`
- `httpx/httpcore` 调整为 `WARNING`
- healthcheck 日志仅在状态变化时打印

## 3. 目录结构

- `app/main.py`：Dispatcher API
- `app/scheduler.py`：调度与对账
- `app/worker_client.py`：Dispatcher -> Adapter HTTP 客户端
- `app/models.py`：Pydantic 模型
- `adapter/main.py`：Adapter 处理入口
- `scripts/init_db.sql`：数据库初始化与增量字段
- `start-all.sh`：容器内一键启动 MinerU + Adapter
- `stop-all.sh`：容器内一键停止 MinerU + Adapter
- `upload-folder.py`：批量上传测试脚本（已打印 task_id/status/result_path）

## 4. 环境要求

- Python 3.10+
- PostgreSQL 13+
- Linux Bash
- 可执行：`mineru-openai-server`
- Adapter 环境可导入：`from mineru.cli.common import do_parse, read_fn`

安装依赖：

```bash
pip install -r requierments.txt
```

## 5. 数据库初始化与增量更新

全量初始化：

```bash
psql -h 127.0.0.1 -p 5432 -U postgres -d my_db -f scripts/init_db.sql
```

如果你只想做去重字段增量：

```sql
alter table if exists tasks
  add column if not exists dedupe_key text;

create index if not exists idx_tasks_dedupe_key
  on tasks(dedupe_key);
```

验证字段：

```sql
select column_name
from information_schema.columns
where table_name='tasks' and column_name='dedupe_key';
```

## 6. 配置说明（config.yaml）

`dispatcher` 关键配置：

- `poll_interval_ms`：调度轮询间隔
- `max_retries`：失败最大重试次数
- `task_timeout_sec`：单任务总超时（调度层）
- `http_timeout_sec`：Dispatcher -> Adapter HTTP 超时
- `cooldown_sec`：worker 失败后冷却
- `healthcheck_interval_sec`：健康检查周期
- `reconcile_interval_sec`：running 对账周期
- `reconcile_not_found_sec`：running 在 worker 查无记录多长时间后回队列
- `pending_timeout_sec`：pending 超时失败（`0` 表示关闭）

`workers`：

- 配置 `worker_id/base_url/device/weight`
- 示例：`npu0 -> http://127.0.0.1:31000`

## 7. 启动与停止

### 7.1 容器内一键启动（MinerU + Adapter）

```bash
chmod +x start-all.sh stop-all.sh
./start-all.sh
```

常用环境变量：

- `DEVICES_CSV`（默认 `0,1,2,3`）
- `MINERU_BASE_PORT`（默认 `30000`）
- `ADAPTER_BASE_PORT`（默认 `31000`）
- `ENGINE`（默认 `vllm`）
- `MEM_UTIL`（默认 `0.8`）
- `MINERU_WARMUP_SEC`（默认 `2`）

示例：

```bash
DEVICES_CSV=0,1 MINERU_BASE_PORT=30000 ADAPTER_BASE_PORT=31000 ./start-all.sh
```

### 7.2 容器内一键停止

```bash
./stop-all.sh
```

### 7.3 外部启动 Dispatcher

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 8. API 概览

Dispatcher：

- `GET /health`
- `POST /v1/tasks`
- `POST /v1/tasks/upload`
- `GET /v1/tasks/{task_id}`
- `GET /v1/workers`

Adapter：

- `GET /health`
- `GET /task/status/{task_id}`
- `POST /process`

## 9. 任务状态

- `pending`：等待调度
- `running`：已分配 worker
- `succeeded`：成功，`result_path` 可用
- `failed`：失败，`error_message` 可用

## 10. Adapter do_parse 默认参数

来自 `adapter/main.py`：

- `backend = vlm-http-client`
- `server_url = MINERU_BASE_URL`
- `p_lang = ch`
- `f_dump_orig_pdf = false`
- `f_draw_layout_bbox = false`
- `f_dump_md = true`

支持通过任务 `options` 覆盖。

## 11. 常见问题

### 11.1 为什么上传成功但 `result_path` 为空？

`/v1/tasks/upload` 创建任务后通常先返回 `pending/running`，这时还没有结果目录。请用 `GET /v1/tasks/{task_id}` 轮询直到 `succeeded`。

### 11.2 为什么出现 `ReadTimeout` / `RemoteProtocolError`？

- `ReadTimeout`：通常是 `http_timeout_sec` 太小
- `RemoteProtocolError`：通常是 Adapter 连接被中断（进程异常、重启或网络抖动）

### 11.3 为什么 worker 日志显示已完成但 DB 还在 `running`？

已通过状态对账机制处理：

- 启动时对账
- 周期性对账

如仍异常，检查：

- Adapter `/task/status/{task_id}` 是否可访问
- `reconcile_interval_sec`、`reconcile_not_found_sec` 配置

### 11.4 为什么 `tasks.backend` 曾经是 `pipeline`？

旧逻辑写死了 `pipeline`。当前版本已改为：

- 创建任务即写真实 backend（或默认 `vlm-http-client`）
- 成功后再用 Adapter 回传 backend 覆盖

## 12. 运行与排障建议

- 查看 worker 健康：`GET /v1/workers`
- 查看任务详情：`GET /v1/tasks/{task_id}`
- 查看日志目录：`logs/`
- 输出目录：`output/<task_id>/`
- PID 目录：`pids/`
