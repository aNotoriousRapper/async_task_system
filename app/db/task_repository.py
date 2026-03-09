import logging
from typing import List

from sqlalchemy import text, func, select
from app.core.enums import TaskStatus


logger = logging.getLogger(__name__)


from sqlalchemy import bindparam

async def fetch_and_claim_tasks(session, worker_id: str, limit: int):

    # 1️⃣ 锁定任务
    select_sql = text("""
        SELECT task_id
        FROM task
        WHERE status = :ready
          AND COALESCE(next_retry_time, execute_time) <= NOW()
        ORDER BY priority DESC,
                 COALESCE(next_retry_time, execute_time)
        LIMIT :limit
        FOR UPDATE SKIP LOCKED
    """)

    result = await session.execute(select_sql, {
        "ready": TaskStatus.READY.value,
        "limit": limit
    })

    rows = result.fetchall()
    if not rows:
        return []

    task_ids = [r.task_id for r in rows]

    # 2️⃣ 批量更新（关键修正）
    update_sql = text("""
        UPDATE task
        SET status       = :running,
            worker_id    = :worker_id,
            lock_time    = NOW(),
            heartbeat_at = NOW(),
            updated_at   = NOW()
        WHERE task_id IN :task_ids
    """).bindparams(bindparam("task_ids", expanding=True))

    await session.execute(update_sql, {
        "running": TaskStatus.RUNNING.value,
        "worker_id": worker_id,
        "task_ids": task_ids
    })

    # 3️⃣ 查询完整数据
    fetch_sql = text("""
        SELECT *
        FROM task
        WHERE task_id IN :task_ids
    """).bindparams(bindparam("task_ids", expanding=True))

    result = await session.execute(fetch_sql, {
        "task_ids": task_ids
    })

    return result.fetchall()



# 拉取可执行任务 即查询状态为ready的项目
async def fetch_ready_tasks(session, limit: int):
    sql = text("""
        SELECT *
        FROM task
        WHERE status = :ready
          AND COALESCE(next_retry_time, execute_time) <= NOW()
        ORDER BY priority DESC,
                 COALESCE(next_retry_time, execute_time) <= NOW()
        LIMIT :limit
    """)

    result = await session.execute(sql, {
        "ready": TaskStatus.READY.value,
        "limit": limit
    })

    return result.fetchall()




# worker线程抢任务
async def pick_task(session, task_id: int, worker_id: str) -> bool:
    logger.info(f"[pick] try task={task_id}")
    sql = text("""
               UPDATE task
               SET status       = :running,
                   worker_id    = :worker_id,
                   lock_time    = NOW(),
                   heartbeat_at = NOW(),
                   updated_at   = NOW()
               WHERE task_id = :task_id
                 AND status = :ready
                 AND execute_time <= NOW()
    """)

    result = await session.execute(sql, {
        "running": TaskStatus.RUNNING.value,
        "ready": TaskStatus.READY.value,
        "worker_id": worker_id,
        "task_id": task_id,
    })
    await session.commit()

    return result.rowcount == 1

# 执行成功更新
async def mark_success(session, task_id):
    logger.info(f"[success] task={task_id}")
    sql = text("""
            UPDATE task
            SET status = :success,
                finished_at = NOW()
            WHERE task_id = :task_id
                AND status = :running
    """)
    result = await session.execute(sql, {
        "success": TaskStatus.SUCCESS.value,
        "running": TaskStatus.RUNNING.value,
        "task_id": task_id,
    })
    await session.commit()
    return result.rowcount == 1

# 执行失败更新
async def mark_failed(session, task_id: int, delay_seconds: int = 10):
    """
    更新任务失败状态：
    - retry_count + 1
    - 如果 retry_count < max_retry → status = READY, execute_time = NOW() + delay
    - 否则 → status = FAILED
    """
    logging.info(f"[failed] task={task_id}")
    sql = text("""
        UPDATE task
        SET retry_count = retry_count + 1,
            status = CASE
                WHEN retry_count < max_retry THEN :ready
                ELSE :failed
            END,
            next_retry_time = CASE
                WHEN retry_count < max_retry THEN NOW() + INTERVAL :delay SECOND
                ELSE next_retry_time
            END
        WHERE task_id = :task_id
          AND status = :running
    """)

    result = await session.execute(sql, {
        "ready": TaskStatus.READY.value,
        "failed": TaskStatus.FAILED.value,
        "task_id": task_id,
        "delay": delay_seconds,
        "running": TaskStatus.RUNNING.value,
    })
    await session.commit()
    return result.rowcount == 1

# 心跳续约
async def heartbeat(session, task_id, worker_id):
    print(f"[heartbeat] task={task_id} worker={worker_id}")
    sql = text("""
        UPDATE task
        SET heartbeat_at = NOW()
        WHERE task_id = :task_id
            AND worker_id = :worker_id
            AND status = :running
    """)

    result = await session.execute(sql, {
        "running": TaskStatus.RUNNING.value,
        "worker_id": worker_id,
        "task_id": task_id,
    })

    await session.commit()
    return result.rowcount == 1

async def reset_stuck_task(session, timeout=10):
    sql = text("""
        UPDATE task
        SET status = :ready,
            worker_id = null,
            lock_time = null,
            heartbeat_at = null,
            updated_at = NOW()
        WHERE status = :running
            AND heartbeat_at < NOW() - INTERVAL :timeout SECOND;
    """)

    result = await session.execute(sql, {
        "ready": TaskStatus.READY.value,
        "running": TaskStatus.RUNNING.value,
        "timeout": timeout,
    })

    await session.commit()
    return result.rowcount

async def set_task_ready(session):
    sql = text("""
        UPDATE task
        SET status = :ready
        WHERE status = :pending
        AND execute_time <= NOW()
        LIMIT :limit;
    """)

    result = await session.execute(sql, {
        "ready": TaskStatus.READY.value,
        "pending": TaskStatus.PENDING.value,
        "limit": 1000,
    })

    await session.commit()
    return result.rowcount


async def fetch_pending_task_ids(
        session,
        limit: int = 300,
        look_ahead_sec: int = 30
) -> list[int]:
    """
    拉取待调度（pending）的任务，判断时间使用 COALESCE(next_retry_time, execute_time)，
    并原子标记为 queued，防止重复分发。

    返回：成功标记为 queued 的 task_id 列表
    """
    # 1. 选出符合条件的 pending 任务（带 SKIP LOCKED 防竞争）
    select_sql = text("""
                      SELECT task_id
                      FROM task
                      WHERE status = :pending
                        AND COALESCE(next_retry_time, execute_time) <= NOW() + INTERVAL :ahead SECOND
                      ORDER BY priority DESC,
                               COALESCE(next_retry_time, execute_time) ASC LIMIT :limit
        FOR
                      UPDATE SKIP LOCKED
                      """)

    result = await session.execute(select_sql, {
        "pending": TaskStatus.PENDING.value,
        "ahead": look_ahead_sec,
        "limit": limit
    })

    rows = result.fetchall()
    if not rows:
        return []

    task_ids = [row[0] for row in rows]  # 或 row.task_id，如果是 named tuple

    # 2. 原子更新状态为 queued（不绑定 worker_id，因为 worker 稍后 claim）
    update_sql = text("""
                      UPDATE task
                      SET status     = :queued,
                          updated_at = NOW()
                      -- 可选：加 dispatched_at = NOW() 等追踪字段
                      WHERE task_id IN :task_ids
                      """).bindparams(bindparam("task_ids", expanding=True))

    await session.execute(update_sql, {
        "queued": TaskStatus.READY.value,  # 假设你有 QUEUED 状态
        "task_ids": task_ids
    })

    return task_ids