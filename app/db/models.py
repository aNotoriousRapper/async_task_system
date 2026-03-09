from sqlalchemy import (
    Column, BigInteger, String, Integer, DateTime, Text, JSON, Index, UniqueConstraint
)
from sqlalchemy.orm import declarative_base
from datetime import datetime


Base = declarative_base()

class TaskModel(Base):
    __tablename__ = "task"

    # ===== 标识与幂等 =====
    task_id = Column(BigInteger, primary_key=True, autoincrement=False)
    idempotency_key = Column(String(128), nullable=False, unique=True)

    # ===== 业务语义 =====
    biz_type = Column(String(64), nullable=False)
    biz_key = Column(String(64), nullable=False)
    payload = Column(JSON, nullable=False)

    # ===== 调度控制 =====
    status = Column(Integer, nullable=False, index=True)   # 映射 TaskStatus
    priority = Column(Integer, nullable=False, default=0)
    execute_time = Column(DateTime, nullable=False, index=True)

    # ===== 执行控制 =====
    worker_id = Column(String(64), nullable=True)
    lock_time = Column(DateTime, nullable=True)
    heartbeat_at = Column(DateTime, nullable=True)

    # ===== 重试控制 =====
    retry_count = Column(Integer, nullable=False, default=0)
    max_retry = Column(Integer, nullable=False, default=3)
    next_retry_time = Column(DateTime, nullable=True)
    last_error = Column(Text, nullable=True)

    # ===== 生命周期 =====
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)
    finished_at = Column(DateTime, nullable=True)

    # ===== 调度类型 =====
    schedule_type = Column(String(16), nullable=False, default="ONCE")
    cron_expr = Column(String(128), nullable=True)

    __table_args__ = (
        # 幂等约束
        UniqueConstraint("idempotency_key", name="uk_idempotency"),

        # 核心索引（与建表 SQL 一致）
        Index("idx_pending_time", "status", "execute_time"),
        Index("idx_ready_pick", "status", "priority", "execute_time"),
        Index("idx_running_recover", "status", "heartbeat_at"),
    )
