import time
import logging
import asyncio

from ..db import get_async_session
from ..db import fetch_pending_task_ids
from ..infrastructure import redis_client
from ..infrastructure.stream_queue import STREAM_NAME

logger = logging.getLogger(__name__)

BATCH_SIZE = 10000  # 每批从 DB 捞多少条推到 stream
SCAN_INTERVAL = 5  # 秒


async def scheduler_loop():
    logger.info("Redis Streams Scheduler 已启动（生产者模式）")

    while True:
        try:
            start = time.time()
            pushed = 0
            logger.info("scheduler循环中...")
            async with get_async_session() as session:
                # 假设你有方法能批量找出需要处理的 task_ids
                # 例如：SELECT id FROM tasks WHERE status='pending' AND next_run <= NOW() LIMIT 500
                task_ids = await fetch_pending_task_ids(session, limit=BATCH_SIZE)

                if not task_ids:
                    await asyncio.sleep(SCAN_INTERVAL)
                    continue

                # 批量推入 stream（效率高）
                for task_id in task_ids:
                    await redis_client.xadd(
                        STREAM_NAME,
                        {"task_id": str(task_id)},  # value 必须是 bytes/str
                        maxlen=1000000  # 可选，防止 stream 无限增长
                    )
                pushed += len(task_ids)

                # 可选：在这里批量标记为 "queued" 状态，避免重复捞
                # await mark_tasks_queued(session, task_ids)

            cost = time.time() - start
            logger.info(f"本次推送 {pushed} 条任务，耗时 {cost:.2f}s")

        except Exception:
            logger.exception("scheduler 异常")

        await asyncio.sleep(SCAN_INTERVAL)

