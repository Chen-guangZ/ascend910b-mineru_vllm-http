# Mineru NPU Dispatcher

Async task dispatcher for routing PDF processing jobs to multiple Mineru worker adapters.

## What this project does

- Receives file tasks through HTTP (`/v1/tasks` and `/v1/tasks/upload`)
- Stores task state in PostgreSQL
- Health-checks worker adapters
- Dispatches tasks to healthy workers with load balancing
- Retries failed tasks with cooldown
- Exposes task/worker status APIs for monitoring

## Architecture

1. Client uploads a task to dispatcher (`app/main.py`, default port `8000`)
2. Dispatcher writes task into `tasks` table as `pending`
3. Scheduler (`app/scheduler.py`) claims pending tasks and selects a healthy worker
4. Worker adapter (`adapter/main.py`, default ports `31000+`) calls local `mineru` CLI
5. Adapter returns `result_path`, dispatcher marks task `succeeded` or `failed`

## Load balancing strategy (current)

The scheduler is now concurrent and load-aware:

- **Concurrent dispatch**: runs multiple jobs in parallel (up to `len(workers)`)
- **Worker selection**: choose lowest `inflight / weight`
- **Tie break**: random (`random()`) to avoid always picking the same worker
- **Health gate**: only `is_healthy=true` workers are eligible
- **Failure handling**:
  - failed worker enters cooldown (`cooldown_sec`)
  - task is retried until `max_retries`
  - after retries exhausted, task becomes `failed`
- **Timeout control**: each worker call is wrapped by `task_timeout_sec`

## Requirements

- Python 3.10+
- PostgreSQL 13+
- Mineru CLI available on PATH (or set `MINERU_BIN`)
- Linux shell for `start-adapter.sh` (recommended server flow)

Install Python deps:

```bash
pip install -r requierments.txt
```

## Database setup

Create database and initialize tables:

```bash
psql -U postgres -d my_db -f scripts/init_db.sql
```

Default DSN in `config.yaml`:

```yaml
database_url: "postgresql://postgres:123456@127.0.0.1:5432/my_db"
```

## Configuration

Main config file: `config.yaml`

- `dispatcher.poll_interval_ms`: scheduling poll interval
- `dispatcher.max_retries`: retry count
- `dispatcher.task_timeout_sec`: timeout per task dispatch call
- `dispatcher.http_timeout_sec`: HTTP timeout to worker
- `dispatcher.cooldown_sec`: worker cooldown after failure
- `dispatcher.healthcheck_interval_sec`: health check interval
- `workers[]`: worker registry (id/base_url/device/weight)

Example worker mapping:

- `npu0 -> http://127.0.0.1:31000`
- `npu1 -> http://127.0.0.1:31001`
- `npu2 -> http://127.0.0.1:31002`
- `npu3 -> http://127.0.0.1:31003`

## Start services

### 1) Start your Mineru backend services

Make sure backend endpoints exist on ports like `30000-30003`.

### 2) Start adapters

Using provided script:

```bash
bash start-adapter.sh
```

By default it starts:

- adapter `31000` -> mineru backend `30000`
- adapter `31001` -> mineru backend `30001`
- adapter `31002` -> mineru backend `30002`
- adapter `31003` -> mineru backend `30003`

Script logs:

- `logs/adapter_31000.log` ... `logs/adapter_31003.log`

### 3) Start dispatcher

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## API overview

- `GET /health`: dispatcher health
- `POST /v1/tasks`: create task by file path
- `POST /v1/tasks/upload`: upload file and create task
- `GET /v1/tasks/{task_id}`: query task status/result
- `GET /v1/workers`: query worker health/inflight/error

## Typical test flow

### Upload one PDF and poll progress

Use `test-upload.py`:

```bash
export TEST_PDF_PATH=/path/to/file.pdf
export DISPATCHER_URL=http://127.0.0.1:8000
python test-upload.py
```

The script prints progress transitions:

- `pending -> running -> succeeded/failed`
- selected `worker_id`
- `retry_count`

### Upload a folder (optional helper)

`upload-folder.py` can submit many PDFs. Edit folder path first.

## Runtime logs and monitoring

Set log level:

```bash
export LOG_LEVEL=INFO
```

Dispatcher logs include:

- task created/uploaded
- task claimed and worker chosen
- dispatch start
- task succeeded/failed/retry
- worker health check failures

Adapter logs include:

- task start/end
- streamed Mineru CLI output lines
- CLI return code on failure

Useful checks:

```bash
curl http://127.0.0.1:8000/v1/workers
curl http://127.0.0.1:31000/health
curl http://127.0.0.1:31001/health
curl http://127.0.0.1:31002/health
curl http://127.0.0.1:31003/health
```

## Task states

- `pending`: waiting in queue
- `running`: assigned to worker
- `succeeded`: finished with `result_path`
- `failed`: permanently failed after retries or non-retryable failure

## Common troubleshooting

1. All tasks go to one worker
   - Check `GET /v1/workers`: only one may be healthy
   - Check adapter `/health` and backend reachability
   - Verify each adapter points to a different Mineru backend port

2. Task stays `pending`
   - Dispatcher cannot find healthy worker
   - Scheduler not started or DB connectivity issue

3. Task always fails quickly
   - `mineru` not found (`MINERU_BIN`)
   - bad file path / permission
   - backend service unavailable

4. Request looks accepted but no progress
   - use `GET /v1/tasks/{task_id}` and dispatcher logs
   - inspect adapter log files under `logs/`

## Important files

- `app/main.py`: dispatcher API
- `app/scheduler.py`: scheduling and load balancing
- `app/worker_client.py`: worker HTTP client
- `adapter/main.py`: worker adapter process endpoint
- `scripts/init_db.sql`: database schema
- `config.yaml`: runtime config
- `start-adapter.sh`: adapter startup script
- `test-upload.py`: upload + status polling demo

