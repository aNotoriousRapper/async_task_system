CREATE TABLE task (
    task_id           BIGINT PRIMARY KEY,

    -- 幂等与业务语义
    idempotency_key   VARCHAR(128) NOT NULL,
    biz_type          VARCHAR(64)  NOT NULL,
    biz_key           VARCHAR(64)  NOT NULL,
    payload           JSON         NOT NULL,

    -- 调度控制
    status            TINYINT      NOT NULL,
    priority          INT          NOT NULL DEFAULT 0,
    execute_time      DATETIME     NOT NULL,

    -- 执行控制
    worker_id         VARCHAR(64),
    lock_time         DATETIME,
    heartbeat_at      DATETIME,

    -- 重试控制
    retry_count       INT          NOT NULL DEFAULT 0,
    max_retry         INT          NOT NULL DEFAULT 3,
    next_retry_time   DATETIME,
    last_error        TEXT,

    -- 生命周期
    created_at        DATETIME     NOT NULL,
    updated_at        DATETIME     NOT NULL,
    finished_at       DATETIME,

    -- 调度类型（预留）
    schedule_type     VARCHAR(16)  NOT NULL DEFAULT 'ONCE',
    cron_expr         VARCHAR(128),

    -- 唯一约束（幂等）
    UNIQUE KEY uk_idempotency (idempotency_key),

    -- 核心索引：Scheduler 扫描待调度任务
    KEY idx_pending_time (status, execute_time),

    -- 核心索引：Worker 抢 READY 任务
    KEY idx_ready_pick (status, priority, execute_time),

    -- 核心索引：RUNNING 回收扫描
    KEY idx_running_recover (status, heartbeat_at)

) ENGINE=InnoDB;
