from .client import redis_client

STREAM_NAME = "task_stream"
GROUP_NAME = "task_group"

async def init_stream():
    try:
        await redis_client.xgroup_create(
            STREAM_NAME,
            GROUP_NAME,
            id="0",
            mkstream=True
        )
    except Exception:
        pass  # group 已存在