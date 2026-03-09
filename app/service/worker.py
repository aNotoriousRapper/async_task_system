import asyncio
import os
import socket
import sys
import time
import traceback
from contextlib import asynccontextmanager
import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.enums import TaskStatus
from ..infrastructure import redis_client
from ..infrastructure.stream_queue import STREAM_NAME, GROUP_NAME

from ..db import (
    get_async_session,
    fetch_and_claim_tasks,
    pick_task,
    mark_success,
    mark_failed,
    heartbeat
)

HEARTBEAT_INTERVAL = 10  # 秒
WORKER_CONCURRENCY = 5   # 并发执行任务数量


logging.basicConfig(level=logging.INFO)

logger = logging.getLogger(__name__)


@asynccontextmanager
async def heartbeat_during_task(task_id: int, worker_id: str, interval: float = HEARTBEAT_INTERVAL):
    stop_event = asyncio.Event()

    async def heartbeat_loop():
        async with get_async_session() as session:
            while not stop_event.is_set():
                try:
                    await heartbeat(session, task_id, worker_id)
                except Exception:
                    pass  # 心跳失败不阻塞任务
                await asyncio.sleep(interval)

    task = asyncio.create_task(heartbeat_loop())
    try:
        yield
    finally:
        stop_event.set()
        await asyncio.shield(task)

# 每个 worker 的唯一标识（建议用 hostname + pid + 随机后缀，避免冲突）

# 并发控制（每个 worker 内部最多同时处理多少任务）
WORKER_CONCURRENCY = 10  # 根据你的机器和任务耗时调整

# 心跳协程（保持你原来的 heartbeat_during_task 逻辑不变）
# async def heartbeat_during_task(task_id: int, worker_id: str):
#     ... （你原来的实现）

async def claim_task(session: AsyncSession, task_id: int, worker_id: str) -> dict | None:
    """
    尝试 claim 任务为 RUNNING
    成功返回 task 完整记录，失败返回 None
    """
    claim_sql = text("""
        UPDATE task
        SET 
            status       = :running,
            worker_id    = :worker_id,
            lock_time    = NOW(),
            heartbeat_at = NOW(),
            updated_at   = NOW()
        WHERE task_id = :task_id
          AND status IN (:queued, :pending)  -- 防止别人先抢或状态已变
    """)

    result = await session.execute(claim_sql, {
        "running": TaskStatus.RUNNING.value,
        "queued": TaskStatus.READY.value,   # 或 READY，根据你实际状态
        "pending": TaskStatus.PENDING.value,
        "worker_id": worker_id,
        "task_id": task_id
    })

    if result.rowcount != 1:
        logger.warning(f"Task {task_id} claim 失败，可能已被他人处理或状态变化")
        return None

    # 查回完整 task 记录
    fetch_sql = text("SELECT * FROM task WHERE task_id = :task_id")
    result = await session.execute(fetch_sql, {"task_id": task_id})
    task_row = result.fetchone()

    if not task_row:
        return None

    # 转成 dict 或 namedtuple，根据你的习惯
    return dict(task_row._mapping)  # 或用你的 Task 模型


async def process_task_from_redis(task_id: int, worker_id: str):
    """
    处理单个从 Redis 消费到的 task_id
    """
    async with get_async_session() as session:
        try:
            # 1. claim 任务
            task_dict = await claim_task(session, task_id, worker_id)
            if not task_dict:
                # claim 失败，不 ack，让它 pending 可被别人重试
                return

            # 转成类似原来的 task 对象（根据你原来 task 是 Row 或 model）
            # 这里假设你用 dict 模拟，实际可替换成你的 Task 模型
            class SimpleTask:
                def __init__(self, d):
                    for k, v in d.items():
                        setattr(self, k, v)

            task = SimpleTask(task_dict)

            # 2. 执行任务 + 心跳
            async with heartbeat_during_task(task.task_id, worker_id):
                logger.info(f"starting execute task: {task.task_id}")
                await execute_task(task)

            # 3. 标记成功
            await mark_success(session, task.task_id)
            await session.commit()

        except Exception as e:
            logger.exception(f"process task {task_id} exception")
            await mark_failed(session, task.task_id)
            await session.rollback()
            # 可选择不 ack，让消息留在 pending 供重试
            # 或 ack 掉，视业务是否需要重试


async def worker_loop(WORKER_ID):
    """
    Redis Streams Consumer 模式的主循环
    """
    logger.info(f"Worker {WORKER_ID} 启动，消费 group: {GROUP_NAME}")

    # 确保 consumer group 存在（幂等）
    try:
        await redis_client.xgroup_create(
            STREAM_NAME,
            GROUP_NAME,
            id="$",  # 从最新消息开始消费
            mkstream=True
        )
    except Exception as e:
        if "BUSYGROUP" not in str(e):
            logger.error("创建 consumer group 失败", exc_info=True)
            raise

    semaphore = asyncio.Semaphore(WORKER_CONCURRENCY)

    while True:
        try:
            # 阻塞读取新消息（或 pending 消息优先）
            # 这里用 xreadgroup 读取 >（新消息），也可结合 xpending + xclaim 回收
            messages = await redis_client.xreadgroup(
                groupname=GROUP_NAME,
                consumername=WORKER_ID,
                streams={STREAM_NAME: ">"},   # 只读新消息
                count=10,                     # 一次最多拉 10 条
                block=5000                    # 阻塞 5 秒，没消息返回 []
            )

            if not messages:
                # 可选：每隔一段时间检查 pending 并 claim 超时消息
                continue
            # messages 结构: [(b'stream_name', [(msg_id, fields), ...])]
            _, msg_list = messages[0]  # 取第一个 stream 的消息

            async def process_one(msg_id, fields):
                async with semaphore:
                    logger.info(fields)
                    task_id_bytes = fields.get("task_id")
                    if not task_id_bytes:
                        logger.info("aaaaaaaaaaaaaaaaaaaa")
                        await redis_client.xack(STREAM_NAME, GROUP_NAME, msg_id)
                        return
                    logger.info("bbbbbbbbbbbbbbbbbbbbbb")
                    try:
                        task_id = int(task_id_bytes)
                        logger.info(f"[{WORKER_ID}] 消费到任务: {task_id}")
                        await process_task_from_redis(task_id, WORKER_ID)
                        # 成功执行 → ack
                        await redis_client.xack(STREAM_NAME, GROUP_NAME, msg_id)
                    except Exception:
                        logger.exception(f"处理 task {task_id} 失败")
                        # 不 ack，让它 pending，可被 XAUTOCLAIM 回收

            # 并行处理本次拉取的消息
            await asyncio.gather(*(process_one(mid, fields) for mid, fields in msg_list))

        except Exception:
            logger.exception("worker loop 异常")
            await asyncio.sleep(3)  # 防止狂刷日志

async def execute_task(task):
    from ..handler import TASK_HANDLERS
    handler = TASK_HANDLERS.get(task.biz_type)
    if not handler:
        raise Exception(f"no handler for biz_type={task.biz_type}")
    logger.info(f"execute task: {task.task_id}")
    await handler(task)