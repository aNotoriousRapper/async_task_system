import asyncio
from . import service

async def main():
    await service.worker_loop("worker-1")

asyncio.run(main())
