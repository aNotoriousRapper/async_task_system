import asyncio
import random
import logging

from .register_handler import register_task_handler
from .register_handler import timing_decorator

# 测试以随机成功率处理任务
@register_task_handler("test_random")
@timing_decorator
async def random_handler(task):
    logging.info(f"[handler] start task={task.task_id}")
    iRandom = random.randint(0, 10)
    if iRandom >= 5:
        raise Exception("任务处理失败")
    await asyncio.sleep(2)
    logging.info(f"[handler] finish task={task.task_id}")


# 测试慢处理任务
@register_task_handler("test_slow")
@timing_decorator
async def slow_handler(task):
    logging.info(f"[handler] start task={task.task_id}")
    await asyncio.sleep(20)   # 故意慢
    logging.info(f"[handler] finish task={task.task_id}")