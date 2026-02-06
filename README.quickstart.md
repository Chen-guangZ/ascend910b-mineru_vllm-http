# Quickstart（最短上手） 昇腾设备mineru-vllm并发任务控制
https://opendatalab.github.io/MinerU/zh/usage/acceleration_cards/Ascend/

wget https://gcore.jsdelivr.net/gh/opendatalab/MinerU@master/docker/china/npu.Dockerfile
docker build --network=host -t mineru:npu-vllm-latest -f npu.Dockerfile .

## 1) 安装依赖

```bash
pip install -r requierments.txt
```


## 2) 初始化数据库（首次）

```bash
psql -h 127.0.0.1 -p 5432 -U postgres -d my_db -f scripts/init_db.sql
```

如果你只需要补 `dedupe_key` 增量：

```sql
alter table if exists tasks
  add column if not exists dedupe_key text;

create index if not exists idx_tasks_dedupe_key
  on tasks(dedupe_key);
```

## 3) 启动服务

### 3.1 容器内启动 MinerU + Adapter

```bash
chmod +x start-all.sh stop-all.sh
./start-all.sh
```

常用参数示例：

```bash
DEVICES_CSV=0,1 MINERU_BASE_PORT=30000 ADAPTER_BASE_PORT=31000 ./start-all.sh
```

### 3.2 容器外启动 Dispatcher（8000）

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4) 关键健康检查

```bash
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8000/v1/workers
curl http://127.0.0.1:31000/health
```

## 5) 快速提交任务

### 文件路径任务

```bash
curl -X POST http://127.0.0.1:8000/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "request_id":"req_demo_001",
    "file_name":"demo.pdf",
    "file_path":"/abs/path/demo.pdf",
    "priority":2,
    "backend":"vlm-http-client",
    "options":{"p_lang":"ch"},
    "user_id":"admin_test1"
  }'
```

### 上传任务

```bash
curl -X POST http://127.0.0.1:8000/v1/tasks/upload \
  -F "file=@/abs/path/demo.pdf" \
  -F "priority=2" \
  -F "user_id=admin_test1" \
  -F "request_id=req_upload_001"
```

## 6) 查询任务结果

```bash
curl http://127.0.0.1:8000/v1/tasks/<task_id>
```

状态说明：

- `pending`：等待调度
- `running`：正在处理
- `succeeded`：成功（看 `result_path`）
- `failed`：失败（看 `error_message`）

## 7) 一键停止（容器内）

```bash
./stop-all.sh
```

## 8) 最常见故障定位命令

查看日志：

```bash
ls -lah logs
tail -n 200 logs/adapter_31000.log
tail -n 200 logs/mineru_30000.log
```

查 worker 状态：

```bash
curl http://127.0.0.1:8000/v1/workers
```

查 stuck 任务：

```sql
select task_id,status,worker_id,retry_count,backend,result_path,error_message,updated_at
from tasks
order by updated_at desc
limit 50;
```

如果出现 `ReadTimeout`：

- 增大 `config.yaml` 的 `dispatcher.http_timeout_sec`
- 保证 `dispatcher.task_timeout_sec >= dispatcher.http_timeout_sec`
- 重启 8000 服务
