from pydantic import BaseModel, Field
from typing import Optional, Dict, Any
from datetime import datetime


class CreateTaskRequest(BaseModel):
    biz_type: str = Field(..., description="任务类型")
    biz_key: str = Field(..., description="业务主键")
    payload: Dict[str, Any] = Field(..., description="任务参数")
    execute_time: Optional[datetime] = Field(None, description="执行时间")
    schedule_type: Optional[str] = Field("ONCE", description="调度类型")