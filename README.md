# Mineru NPU Dispatcher（中文文档）

这是一个用于 PDF 解析任务的异步调度系统：  
由 Dispatcher 负责排队和分发，由多个 Adapter 对接 MinerU 后端执行实际解析。

## 项目功能

- 提供任务创建接口（文件路径 / 文件上传）
- 任务状态持久化到 PostgreSQL
- 定时健康检查 Worker（Adapter）
- 按负载分配任务，支持失败重试与冷却
- 提供任务与 Worker 状态查询接口

## 架构说明

1. 客户端请求 Dispatcher 创建任务（`/v1/tasks` 或 `/v1/tasks/upload`）
2. 任务写入 `tasks` 表，初始状态为 `pending`
3. Scheduler 抢占待处理任务并选择健康 Worker
4. Dispatcher 调用对应 Adapter 的 `/process`
5. Adapter 调用 `mineru.cli.common.do_parse(...)` 执行解析
6. Dispatcher 根据执行结果更新任务状态（`succeeded` / `failed` / 重试）

> 当前 Adapter 已改为 Python 直接调用 `do_parse`，不再依赖 `mineru` CLI 子进程。

## 目录结构（关键）

- `app/main.py`：Dispatcher API 入口
- `app/scheduler.py`：调度、重试、状态更新
- `app/worker_client.py`：Dispatcher -> Adapter 的 HTTP 调用
- `adapter/main.py`：Adapter 服务（`/health`、`/process`）
- `config.yaml`：运行配置
- `scripts/init_db.sql`：数据库初始化脚本
- `start-all.sh`：容器内一键启动 MinerU 后端 + Adapter
- `stop-all.sh`：容器内一键停止 MinerU 后端 + Adapter

## 运行环境

- Python 3.10+
- PostgreSQL 13+
- Linux Bash 环境（容器内执行脚本）
- `mineru-openai-server` 可执行
- Adapter 所在 Python 环境可导入：
  - `from mineru.cli.common import do_parse, read_fn`

安装依赖：

```bash
pip install -r requierments.txt
```

## 数据库初始化

```bash
psql -U postgres -d my_db -f scripts/init_db.sql
```

默认数据库配置（`config.yaml`）：

```yaml
database_url: "postgresql://postgres:123456@127.0.0.1:5432/my_db"
```

## 配置说明（config.yaml）

### dispatcher

- `poll_interval_ms`：调度轮询间隔
- `max_retries`：最大重试次数
- `task_timeout_sec`：单个任务调度调用总超时（`asyncio.wait_for`）
- `http_timeout_sec`：Dispatcher 调 Adapter 的 HTTP 超时（`httpx`）
- `cooldown_sec`：Worker 失败后冷却时间
- `healthcheck_interval_sec`：健康检查间隔

### workers

- 配置 Worker 列表（`worker_id`、`base_url`、`device`、`weight`）
- 常见映射示例：
  - `npu0 -> http://127.0.0.1:31000`
  - `npu1 -> http://127.0.0.1:31001`
  - `npu2 -> http://127.0.0.1:31002`
  - `npu3 -> http://127.0.0.1:31003`

## 启动方式

### A. 容器内一键启动（MinerU 后端 + Adapter）

```bash
chmod +x start-all.sh stop-all.sh
./start-all.sh
```

默认参数：

- `DEVICES_CSV=0,1,2,3`
- `MINERU_BASE_PORT=30000`
- `ADAPTER_BASE_PORT=31000`
- `ENGINE=vllm`
- `MEM_UTIL=0.8`
- `MINERU_WARMUP_SEC=2`

示例（只启两张卡）：

```bash
DEVICES_CSV=0,1 MINERU_BASE_PORT=30000 ADAPTER_BASE_PORT=31000 ./start-all.sh
```

### B. 容器内一键停止

```bash
./stop-all.sh
```

### C. 外部手动启动 Dispatcher（推荐与你现网一致）

在容器外虚拟环境启动主调度服务：

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## API 概览

### Dispatcher

- `GET /health`
- `POST /v1/tasks`
- `POST /v1/tasks/upload`
- `GET /v1/tasks/{task_id}`
- `GET /v1/workers`

### Adapter

- `GET /health`
  - 返回 `parse_mode=do_parse`
  - 返回 `mineru_ready`（是否成功导入 MinerU Python 模块）
- `POST /process`

## Adapter 的 do_parse 行为

`adapter/main.py` 默认参数：

- `backend = vlm-http-client`
- `server_url = MINERU_BASE_URL`
- `p_lang = ch`
- `f_dump_orig_pdf = false`
- `f_draw_layout_bbox = false`
- `f_dump_md = true`

可通过任务 `options` 覆盖：

- `backend`
- `server_url` / `mineru_base_url`
- `p_lang` / `p_lang_list`
- `f_dump_orig_pdf`
- `f_draw_layout_bbox`
- `f_dump_md`

## 日志与输出

- 日志目录：`logs/`
  - `mineru_<port>.log`
  - `adapter_<port>.log`
- PID 目录：`pids/`
- 输出目录：`output/<task_id>/`

## 状态流转

- `pending`：待调度
- `running`：已分配到 Worker 执行中
- `succeeded`：执行成功，写入 `result_path`
- `failed`：重试耗尽或不可恢复失败

## 常见问题排查

1. Worker 日志显示处理完成，但数据库是 `failed` 且 `error_message=ReadTimeout`
   - 根因通常是 Dispatcher 等待 Adapter HTTP 响应超时（`http_timeout_sec`）
   - 建议调大 `http_timeout_sec`，并确保 `task_timeout_sec >= http_timeout_sec`

2. 任务长期 `pending`
   - 检查 `GET /v1/workers` 是否有健康 Worker
   - 检查 Adapter `/health`、端口映射是否正确

3. Adapter `/health` 中 `mineru_ready=false`
   - Adapter 运行环境未正确安装/导入 MinerU Python 包

4. 某些 Worker 总是拿不到任务
   - 检查 `workers` 配置、`weight`、健康状态和 cooldown 情况
