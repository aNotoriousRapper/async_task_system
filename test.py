import asyncio
from app import service

async def main():
    await service.worker_loop("worker-1")

asyncio.run(main())
