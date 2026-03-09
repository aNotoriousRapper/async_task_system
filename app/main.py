import os
import sys
import json
import time
import datetime

from contextlib import asynccontextmanager
from datetime import datetime as dt
from sqlite3 import IntegrityError
from fastapi import FastAPI, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from redis.asyncio import Redis

from .api import task
from .db import get_db

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("應用啟動中...")
    sys.stdout.flush()

    yield

    print("應用正在關閉...")
    sys.stdout.flush()



app = FastAPI(title="Task Arrange System - Connection Test", lifespan=lifespan)
app.include_router(task.router)


# ────────────────────────────────────────────────
#  数据库连接（从环境变量读取，推荐这种写法）
# ────────────────────────────────────────────────

# ────────────────────────────────────────────────
#  Redis 连接
# ────────────────────────────────────────────────
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

async def get_redis() -> Redis:
    client = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        await client.ping()  # 提前验证连接
        yield client
    finally:
        await client.aclose()

# ────────────────────────────────────────────────
# 测试路由
# ────────────────────────────────────────────────

@app.get("/health", summary="服务健康检查")
async def health():
    """最简单的存活检查"""
    return {"status": "ok", "message": "FastAPI is running"}


@app.get("/test/mysql/read", summary="测试 MySQL 连接 - 只读")
async def test_mysql_read(db: AsyncSession = Depends(get_db)):
    try:
        result = await db.execute(text("SELECT 1 + 41 AS answer, DATABASE() AS db_name, VERSION() AS mysql_version"))
        row = result.fetchone()
        return {
            "status": "connected",
            "answer": row[0],
            "current_database": row[1],
            "mysql_version": row[2]
        }
    except Exception as e:
        raise HTTPException(500, detail=f"MySQL connection failed: {str(e)}")


@app.post("/test/mysql/write", summary="测试 MySQL 写权限")
async def test_mysql_write(db: AsyncSession = Depends(get_db)):
    try:
        # 创建一个临时测试表（如果不存在）
        await db.execute(text("""
            CREATE TABLE IF NOT EXISTS temp_test (
                id INT AUTO_INCREMENT PRIMARY KEY,
                message VARCHAR(100) NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """))

        # 插入一条记录
        result = await db.execute(text("""
            INSERT INTO temp_test (message) VALUES (:msg)
        """), {"msg": "Hello from FastAPI test @ " + os.getenv("TZ", "unknown")})

        await db.commit()

        inserted_id = result.lastrowid

        return {
            "status": "write_success",
            "inserted_id": inserted_id,
            "message": "Test record inserted"
        }
    except Exception as e:
        await db.rollback()
        raise HTTPException(500, detail=f"MySQL write test failed: {str(e)}")


@app.get("/test/redis", summary="测试 Redis 读写删除")
async def test_redis(redis: Redis = Depends(get_redis)):
    key = "fastapi:health:test"
    value = "Redis works! " + str(os.getpid())

    try:
        await redis.set(key, value, ex=60)          # 设置，60秒过期
        got = await redis.get(key)
        ttl = await redis.ttl(key)
        deleted = await redis.delete(key)

        return {
            "status": "connected",
            "set_value": value,
            "got_value": got,
            "ttl_seconds": ttl,
            "deleted_keys": deleted
        }
    except Exception as e:
        raise HTTPException(500, detail=f"Redis test failed: {str(e)}")


@app.get("/test/all", summary="一次性检查 MySQL + Redis")
async def test_all(
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis)
):
    mysql_ok = False
    redis_ok = False
    details = {}

    # 测试 MySQL
    try:
        result = await db.execute(text("SELECT 1"))
        if result.scalar() == 1:
            mysql_ok = True
            details["mysql"] = "OK"
    except Exception as e:
        details["mysql"] = f"FAILED: {str(e)}"

    # 测试 Redis
    try:
        await redis.ping()
        redis_ok = True
        details["redis"] = "OK"
    except Exception as e:
        details["redis"] = f"FAILED: {str(e)}"

    return {
        "all_ok": mysql_ok and redis_ok,
        "details": details
    }

@app.post("/test/insert_record", summary="创建任务")
async def test_insert_record(db: AsyncSession = Depends(get_db)):
    i_timestamp = int(time.time())
    idem_key = f"order_10001_pay_{i_timestamp}"
    print(type(db.bind))
    print(db.bind)
    insert_sql = text("""
        INSERT INTO task (
            task_id,
            idempotency_key,
            biz_type,
            biz_key,
            payload,
            status,
            execute_time,
            schedule_type,
            created_at,
            updated_at
        )
        VALUES (
            :task_id,
            :idempotency_key,
            :biz_type,
            :biz_key,
            :payload,
            :status,
            :execute_time,
            :schedule_type,
            :created_at,
            :updated_at
        )
    """)

    select_sql = text("""
        SELECT task_id
        FROM task
        WHERE idempotency_key = :idempotency_key
        LIMIT 1
    """)

    params = {
        "task_id": i_timestamp,
        "idempotency_key": idem_key,
        "biz_type": "debug_sleep",
        "biz_key": "10001",
        "payload": json.dumps({"order_id": 10001}),  # MySQL JSON 支持 dict
        "status": 1,
        "execute_time": dt.now(datetime.UTC),
        "schedule_type": "ONCE",
        "created_at": dt.now(datetime.UTC),
        "updated_at": dt.now(datetime.UTC),
    }

    try:
        async with db.begin():
            await db.execute(insert_sql, params)

        return {
            "status": "insert_success",
            "new_task_id": i_timestamp,
            "message": "Test task inserted"
        }

    except IntegrityError:
        # 事务已自动 rollback
        result = await db.execute(select_sql, {
            "idempotency_key": idem_key
        })
        row = result.first()

        return {
            "status": "insert_failed",
            "duplicated_task_id": row.task_id if row else None,
            "message": "already exists"
        }

