from urllib import request

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.task import CreateTaskRequest
from app.db import get_db
from app.service import create_task_service
from app.service import query_task_service
from app.service import retry_task_service
from app.service import cancel_task_service


router = APIRouter(prefix="/task", tags=["Task"])



@router.post("/create", summary="创建任务")
async def create_task(
    req: CreateTaskRequest,
    db: AsyncSession = Depends(get_db)
):
    return await create_task_service(req, db)

@router.get("/{task_id}", summary="查询任务")
async def query_task(task_id: int, db: AsyncSession = Depends(get_db)):
    result = await query_task_service(task_id, db)
    if result:
        return {
            "code": 200,
            "data": result,
        }
    return {"code": 404, "msg": "未找到id为{}的任务".format(task_id)}

@router.get("/{task_id}/retry", summary="手动重试任务")
async def retry_task(task_id: int, db: AsyncSession = Depends(get_db)):
    result = await retry_task_service(task_id, db)
    if result:
        return {"code": 200, "msg": "成功手动重试任务"}
    return {"code": 400, "msg": "手动重试任务失败"}

@router.get("/{task_id}/cancel", summary="取消任务")
async def cancel_task(task_id: int, db: AsyncSession = Depends(get_db)):
    result = await cancel_task_service(task_id, db)
    if result:
        return {"code": 200, "msg": "成功取消任务"}
    return {"code": 400, "msg": "取消任务失败"}
