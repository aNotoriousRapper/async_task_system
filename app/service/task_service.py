import time
import json

from datetime import datetime, UTC
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from snowflake import SnowflakeGenerator

from app.core.enums import TaskStatus
from app.schemas.task import CreateTaskRequest


snowflake_gen = SnowflakeGenerator(1)

async def create_task_service(req: CreateTaskRequest, db: AsyncSession):
    task_id = next(snowflake_gen)
    execute_time = req.execute_time or datetime.now(UTC)
    ready_flag = req.execute_time <= datetime.now(UTC)
    idempotency_key = f"{req.biz_type}_{req.biz_key}_{task_id}"

    insert_sql = text("""
                      INSERT INTO task (task_id,
                                        idempotency_key,
                                        biz_type,
                                        biz_key,
                                        payload,
                                        status,
                                        execute_time,
                                        schedule_type,
                                        created_at,
                                        updated_at)
                      VALUES (:task_id,
                              :idempotency_key,
                              :biz_type,
                              :biz_key,
                              :payload,
                              :status,
                              :execute_time,
                              :schedule_type,
                              :created_at,
                              :updated_at)
                      """)

    select_sql = text("""
                      SELECT task_id
                      FROM task
                      WHERE idempotency_key = :idempotency_key
                      LIMIT 1
                      """)

    params = {
        "task_id": task_id,
        "idempotency_key": idempotency_key,
        "biz_type": req.biz_type,
        "biz_key": req.biz_key,
        "payload": json.dumps(req.payload),
        "status": ready_flag,  # READY
        "execute_time": execute_time,
        "schedule_type": req.schedule_type,
        "created_at": datetime.now(UTC),
        "updated_at": datetime.now(UTC),
    }

    try:
        async with db.begin():
            await db.execute(insert_sql, params)

        return {
            "status": "success",
            "task_id": task_id,
            "idempotency_key": idempotency_key
        }

    except IntegrityError:
        result = await db.execute(select_sql, {
            "idempotency_key": idempotency_key
        })
        row = result.first()

        return {
            "status": "duplicated",
            "task_id": row.task_id if row else None
        }

async def query_task_service(task_id: int, db: AsyncSession):
    select_sql = text("""
        SELECT status, retry_count, last_error, execute_time, created_at, updated_at 
        FROM task
        WHERE task_id = :task_id
    """)

    try:
        async with db.begin():
            result = await db.execute(select_sql, {"task_id": task_id})
            row = result.first()
        return {
            "task_id": task_id,
            "status": row.status,
            "retry_count": row.retry_count,
            "last_error": row.last_error,
            "execute_time": row.execute_time,
            "created_at": row.created_at,
            "updated_at": row.updated_at
        }
    except Exception as e:
        return {}

async def retry_task_service(task_id: int, db: AsyncSession):
    update_sql = text("""
        UPDATE task
        SET status = :ready,
            retry_count = :retry_count,
            updated_at = NOW(),
            next_retry_time = NOW()
        WHERE task_id = :task_id
            AND status = :failed
    """)


    try:
        async with db.begin():
            result = await db.execute(update_sql, {
                "ready": TaskStatus.READY.value,
                "retry_count": 0,
                "task_id": task_id,
                "failed": TaskStatus.FAILED.value
            })
            affected_rows = result.rowcount  # type: ignore[attr-defined]
            return affected_rows

    except Exception as e:
        return 0


async def cancel_task_service(task_id: int, db: AsyncSession):
    update_sql = text("""
        UPDATE task
        SET status = :canceled
        WHERE task_id = :task_id
            AND status != :canceled
            AND status != :success
    """)


    try:
        async with db.begin():
            result = await db.execute(update_sql, {
                "canceled": TaskStatus.CANCELED.value,
                "success": TaskStatus.SUCCESS.value,
                "task_id": task_id,
            })
            affected_rows = result.rowcount  # type: ignore[attr-defined]
            return affected_rows

    except Exception as e:
        return 0