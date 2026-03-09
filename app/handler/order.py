import asyncio
import logging

from .register_handler import register_task_handler

logger = logging.getLogger(__name__)

@register_task_handler("order_handler")
async def order_handler(task):
    await asyncio.sleep(2)


@register_task_handler("order_create")
async def order_handler(task):
    logger.info("--- order_create ---")

@register_task_handler("order_pay")
async def order_handler(task):
     logger.info("--- order_pay ---")

@register_task_handler("order_cancel")
async def order_handler(task):
     logger.info("--- order_cancel ---")

@register_task_handler("user_register")
async def order_handler(task):
     logger.info("--- user_register ---")

@register_task_handler("point_expire")
async def order_handler(task):
     logger.info("--- point_expire ---")

@register_task_handler("user_login")
async def order_handler(task):
     logger.info("--- user_login ---")

@register_task_handler("coupon_issue")
async def order_handler(task):
     logger.info("--- coupon_issue ---")

@register_task_handler("coupon_use")
async def order_handler(task):
     logger.info("--- coupon_use ---")

@register_task_handler("refund_apply")
async def order_handler(task):
     logger.info("--- refund_apply ---")

@register_task_handler("message_push")
async def order_handler(task):
     logger.info("--- message_push ---")

@register_task_handler("report_generate")
async def order_handler(task):
     logger.info("--- report_generate ---")