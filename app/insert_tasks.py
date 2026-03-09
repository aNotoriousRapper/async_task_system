# -*- coding: utf-8 -*-
import asyncio
import time
import random
import json
import uuid
from datetime import datetime, timedelta
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text
from faker import Faker
from snowflake import SnowflakeGenerator

# =====================================
#  修改这部分为你自己的连接信息
# ─── 配置 ───
DATABASE_URL = "mysql+aiomysql://app:app123456@mysql:3306/app_db?charset=utf8mb4"

engine = create_async_engine(
    DATABASE_URL,
    echo=False,
    pool_size=5,
    max_overflow=10,
)

fake = Faker(['zh_CN', 'en_US'])  # 支持中英文混合
snow_gen = SnowflakeGenerator(1)

# 假设的枚举值（请根据实际业务替换）
BIZ_TYPES = [
    "order_create", "order_pay", "order_cancel",
    "user_register", "user_login", "point_expire",
    "coupon_issue", "coupon_use", "refund_apply",
    "message_push", "report_generate"
]

PAYLOAD_TEMPLATES = {
    "order_create": {"order_id": "", "amount": 0, "items": []},
    "order_pay": {"order_id": "", "payment_method": "wechat", "trade_no": ""},
    "user_register": {"user_id": "", "channel": "wechat_mini", "invite_code": ""},
}


def random_future_seconds(max_sec=3600 * 24 * 3):
    """随机 [现在 ~ 现在+3天] 的时间"""
    return datetime.now() + timedelta(seconds=random.randint(10, max_sec))


def generate_one_task():
    biz_type = random.choice(BIZ_TYPES)

    # 构造一个相对合理的 payload
    payload_base = PAYLOAD_TEMPLATES.get(biz_type, {"data": "test payload"})
    payload = payload_base.copy()

    if "order" in biz_type:
        payload["order_id"] = f"ORD{random.randint(10000000, 99999999)}"
        if "amount" in payload:
            payload["amount"] = round(random.uniform(9.9, 4999.9), 2)
    elif "user" in biz_type:
        payload["user_id"] = f"UID{fake.uuid4()[:8].upper()}"

    # 让 payload 看起来更真实一些
    if random.random() < 0.4:
        payload["extra"] = {
            "ip": fake.ipv4(),
            "ua": fake.user_agent(),
            "ts": int(time.time() * 1000)
        }

    idempotency_key = f"{biz_type}_{uuid.uuid4().hex[:32]}"

    # execute_time = random_future_seconds()
    execute_time = datetime.now()

    return {
        "task_id": next(snow_gen),
        "idempotency_key": idempotency_key,
        "biz_type": biz_type,
        "biz_key": f"{biz_type}_{random.randint(100000, 999999999)}",
        "payload": json.dumps(payload, ensure_ascii=False),

        "status": 0,  # ← Pending
        "priority": random.randint(0, 10),
        "execute_time": execute_time,

        "retry_count": 0,
        "max_retry": random.choice([3, 5, 8, 10]),
        "next_retry_time": None,
        "last_error": None,

        "created_at": datetime.now(),
        "updated_at": datetime.now(),
        "finished_at": None,

        "schedule_type": "ONCE",
        "cron_expr": None,
    }


async def bulk_insert_tasks(total=100_000, batch_size=4000):
    print(f"开始生成并插入 {total:,} 条模拟任务（status=Pending）...")

    start_time = time.time()
    inserted = 0

    async with engine.connect() as conn:
        # 可选：临时关闭外键（如果有外键约束且数据量很大）
        # conn.execute(text("SET FOREIGN_KEY_CHECKS = 0;"))

        for i in range(0, total, batch_size):
            batch = [generate_one_task() for _ in range(min(batch_size, total - i))]

            await conn.execute(
                text("""
                     INSERT INTO task (task_id, idempotency_key, biz_type, biz_key, payload,
                                       status, priority, execute_time,
                                       retry_count, max_retry,
                                       created_at, updated_at,
                                       schedule_type)
                     VALUES (:task_id, :idempotency_key, :biz_type, :biz_key, :payload,
                             :status, :priority, :execute_time,
                             :retry_count, :max_retry,
                             :created_at, :updated_at,
                             :schedule_type)
                     """),
                batch
            )
            await conn.commit()

            inserted += len(batch)
            elapsed = time.time() - start_time
            speed = inserted / elapsed if elapsed > 0 else 0
            print(f"  已插入 {inserted:>8,} / {total:,} 条   "
                  f"速度 ≈ {speed:,.0f} 条/秒   用时 {elapsed:.1f}s")

        # 如果上面关闭了外键，可在此恢复
        # conn.execute(text("SET FOREIGN_KEY_CHECKS = 1;"))

    total_time = time.time() - start_time
    print(f"\n完成！共插入 {inserted:,} 条数据，耗时 {total_time:.2f} 秒 "
          f"(平均 {inserted / total_time:,.0f} 条/秒)")


if __name__ == "__main__":
    # 你可以改成更大的数字测试，例如 500000
    asyncio.run(bulk_insert_tasks(total=100_000, batch_size=5000))