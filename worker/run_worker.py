import os
import sys
import uuid
import socket
import logging
import asyncio


from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from sqlalchemy.exc import OperationalError, DatabaseError, InterfaceError

from app.db import get_async_session
from app.service import worker_loop, watchdog_loop, scheduler_loop

logger = logging.getLogger(__name__)


@retry(
    retry=retry_if_exception_type((OperationalError, DatabaseError, InterfaceError)),
    stop=stop_after_attempt(60),               # 最多重试 60 次
    wait=wait_exponential(multiplier=1, min=2, max=30),  # 等待时间逐渐增加
    reraise=True,
    before_sleep=lambda rs: print(f"数据库连接重试... 第 {rs.attempt_number} 次，等待 {rs.next_action.sleep:.1f} 秒")
)
async def ensure_db_connected():
    async with get_async_session() as session:
        await session.execute(text("SELECT 1"))

def generate_worker_id() -> str:
    hostname = socket.gethostname()
    pid = os.getpid()
    return f"{hostname}-{pid}-{uuid.uuid4().hex[:6]}"


# 在 worker 启动时调用
async def main():
    logger.info("等待数据库就绪...")
    await ensure_db_connected()
    logger.info("数据库连接成功，启动worker线程...")
    # 再启动 worker_loop(worker_id)
    worker_id = generate_worker_id()
    asyncio.create_task(worker_loop(worker_id))
    # asyncio.create_task(watchdog_loop())
    asyncio.create_task(scheduler_loop())
    sys.stdout.flush()
    # 阻塞主协程 避免被杀
    await asyncio.Event().wait()


# 从环境变量读取（跟你的 docker-compose 一致）
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "mysql+aiomysql://app:app123456@mysql:3306/app_db?charset=utf8mb4"
)

async def test_connection():
    print("开始测试数据库连接...")
    print("连接字符串:", DATABASE_URL)
    print("-" * 50)

    engine = create_async_engine(DATABASE_URL, echo=False)

    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1 AS ok, DATABASE() AS db_name, VERSION() AS version"))
            row = result.fetchone()
            print("连接成功！")
            print(f"返回结果: {row}")
            print(f"当前数据库: {row.db_name}")
            print(f"MySQL 版本: {row.version}")
            print("测试通过！")
    except Exception as e:
        print("连接失败！")
        print("错误信息:", str(e))
        print("请检查：")
        print("1. MySQL 服务是否启动")
        print("2. host 是否正确（应该是 'mysql'）")
        print("3. 用户名/密码是否正确")
        print("4. 网络是否通（在容器内 ping mysql）")
    finally:
        await engine.dispose()
        print("\n测试结束")



if __name__ == "__main__":
    asyncio.run(main())