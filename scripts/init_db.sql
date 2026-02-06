create table if not exists tasks (
  task_id        text primary key,
  request_id     text unique,
  file_name      text not null,
  file_path      text not null,
  status         text not null default 'pending',   -- pending/running/succeeded/failed
  priority       int  not null default 0,
  backend        text not null default 'pipeline',
  options        jsonb,
  result_path    text,
  error_message  text,
  worker_id      text,
  retry_count    int not null default 0,
  user_id        text,

  created_at     timestamptz not null default now(),
  started_at     timestamptz,
  completed_at   timestamptz,
  updated_at     timestamptz not null default now()
);

create index if not exists idx_tasks_status
  on tasks(status);

create index if not exists idx_tasks_priority
  on tasks(priority desc, created_at asc);

create index if not exists idx_tasks_created
  on tasks(created_at);

create index if not exists idx_tasks_worker
  on tasks(worker_id);

create index if not exists idx_tasks_user
  on tasks(user_id);

create table if not exists workers (
  worker_id       text primary key,        -- 例如 npu0 / hostA:30000
  base_url        text not null,            -- 例如 http://127.0.0.1:31000
  device          text,
  weight          int not null default 1,

  is_healthy      boolean not null default true,
  last_heartbeat  timestamptz not null default now(),
  inflight        int not null default 0,

  last_error      text,
  updated_at      timestamptz not null default now()
);

alter table if exists tasks
  add column if not exists dedupe_key text;

create index if not exists idx_tasks_dedupe_key
  on tasks(dedupe_key);
