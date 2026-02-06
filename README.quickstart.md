# Quickstart（最短上手版）

目标：最少命令把系统跑起来，并能快速定位常见故障。

---

## 1) 安装依赖

```bash
pip install -r requierments.txt
```

---

## 2) 初始化数据库（首次）

```bash
psql -h 127.0.0.1 -p 5432 -U postgres -d my_db -f scripts/init_db.sql
```

仅补去重字段（已有库增量）：

```sql
alter table if exists tasks
  add column if not exists dedupe_key text;

create index if not exists idx_tasks_dedupe_key
  on tasks(dedupe_key);
```

---

## 3) 容器内启动 MinerU + Adapter

```bash
chmod +x start-all.sh stop-all.sh
./start-all.sh
```

常用启动示例：

```bash
DEVICES_CSV=0,1 ./start-all.sh
DEVICES_CSV=0,1 ADAPTER_CHILD_TIMEOUT_SEC=7200 ./start-all.sh
```

说明：

- `start-all.sh` 会启动 `30000+` MinerU 与 `31000+` adapter
- adapter 已带守护重启（端口挂了会自动拉起）

---

## 4) 外部启动 dispatcher（8000）

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

---

## 5) 健康检查

```bash
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8000/v1/workers
curl http://127.0.0.1:31000/health
```

---

## 6) 提交任务

文件路径任务：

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

上传任务：

```bash
curl -X POST http://127.0.0.1:8000/v1/tasks/upload \
  -F "file=@/abs/path/demo.pdf" \
  -F "priority=2" \
  -F "user_id=admin_test1" \
  -F "request_id=req_upload_001"
```

---

## 7) 查任务结果

```bash
curl http://127.0.0.1:8000/v1/tasks/<task_id>
```

状态：

- `pending`
- `running`
- `succeeded`（看 `result_path`）
- `failed`（看 `error_message`）

---

## 8) 一键停止（容器内）

```bash
./stop-all.sh
```

---

## 9) 最关键排障命令

看日志目录：

```bash
ls -lah logs
```

看某个 adapter：

```bash
tail -n 200 logs/adapter_31001.log
tail -n 200 logs/adapter_31001.fault.log
```

确认是否发生自动重启：

```bash
grep -n "SUPERVISOR" logs/adapter_31001.log | tail -n 20
```

看 MinerU 后端：

```bash
tail -n 200 logs/mineru_30001.log
```

查 DB 最近任务：

```sql
select task_id,status,worker_id,retry_count,backend,result_path,error_message,updated_at
from tasks
order by updated_at desc
limit 50;
```

