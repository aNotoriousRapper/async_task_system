import os
import uuid
import socket
import asyncio


from venv import logger
from sqlalchemy import text
from datetime import datetime, UTC, timedelta

from ..db import reset_stuck_task
from ..db import get_async_session
from ..config import HEARTBEAT_CHECK_INTERVAL



async def watchdog_loop():
    logger.info("watchdog线程已启动...")
    while True:
        try:
            async with get_async_session() as session:
                # todo 需要上互斥锁 只能启动一个watch dog线程
                OWNER_ID = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
                locked = await acquire_watchdog_lock(session, OWNER_ID)
                if not locked:
                    await asyncio.sleep(5)
                    continue

                await reset_stuck_task(session)

        finally:
            await asyncio.sleep(HEARTBEAT_CHECK_INTERVAL)



LOCK_TIMEOUT = 30  # 秒

async def acquire_watchdog_lock(session, owner_id):
    now = datetime.now(UTC)
    expire_threshold = now - timedelta(seconds=LOCK_TIMEOUT)

    result = await session.execute(
        text("""
             INSERT INTO distributed_lock (lock_name, owner, updated_at)
             VALUES ('watchdog', :owner, :now)
             ON DUPLICATE KEY UPDATE owner      = IF(
                     owner = :owner OR updated_at < :expire_threshold,
                     :owner,
                     owner -- 不符合条件 → 保持原 owner 不变
                                                  ),
                                     updated_at = IF(
                                             owner = :owner OR updated_at < :expire_threshold,
                                             :now,
                                             updated_at -- 不符合条件 → 保持原时间不变
                                                  )
             """),
        {
            "owner": owner_id,
            "now": now,
            "expire_threshold": expire_threshold,
        }
    )

    await session.commit()

    return result.rowcount > 0


async def release_watchdog_lock(session, owner_id: str):
    await session.execute(
        text("""
            DELETE FROM distributed_lock
            WHERE lock_name = 'watchdog'
            AND owner = :owner
        """),
        {"owner": owner_id}
    )
    await session.commit()