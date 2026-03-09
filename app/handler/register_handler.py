import time
import logging
import functools


# 业务处理函数注册表
TASK_HANDLERS = {}

def register_task_handler(biz_type):
    def wrapper(func):
        TASK_HANDLERS[biz_type] = func
        return func
    return wrapper


def timing_decorator(func):
    """
    异步函数的计时装饰器
    - 记录开始/结束时间
    - 计算耗时（秒）
    - 支持 sync 和 async 函数
    """

    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        start_time = time.perf_counter()  # 高精度计时

        try:
            result = await func(*args, **kwargs)
            return result
        finally:
            end_time = time.perf_counter()
            elapsed = end_time - start_time
            # 可以记录 task_id、函数名等上下文
            task = args[0] if args else None  # 假设第一个参数是 task 对象
            task_id = getattr(task, 'task_id', 'unknown')

            logging.info(
                f"[timing] {func.__name__} | task={task_id} | "
                f"耗时 {elapsed:.3f} 秒"
            )
            # 如果你想更详细，可以记录到 metrics、Prometheus 等

    return wrapper