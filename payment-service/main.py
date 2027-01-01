from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import select
import aio_pika
import json
import asyncio

from config import settings
from database import AsyncSessionLocal, engine

class Base(DeclarativeBase):
    pass

class PaymentDB(Base):
    __tablename__ = "payments"
    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    order_id: Mapped[int] = mapped_column(unique=True)
    status: Mapped[str] = mapped_column(default="PROCESSED")

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    consumer = asyncio.create_task(consume_messages())
    try:
        yield
    finally:
        consumer.cancel()
        with suppress(asyncio.CancelledError):
            await consumer
        await engine.dispose()

app = FastAPI(title="Payment Service API", lifespan=lifespan)

async def publish_event(event_name: str, payload: dict):
    queue_name = {
        "PaymentProcessed": "order_status_events",
        "PaymentRefunded": "order_status_events",
    }[event_name]
    connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
    async with connection:
        channel = await connection.channel()
        await channel.declare_queue(queue_name, durable=True)
        message_body = json.dumps({"event_name": event_name, **payload}).encode()
        await channel.default_exchange.publish(
            aio_pika.Message(body=message_body),
            routing_key=queue_name
        )

async def process_payment(order_data: dict):
    order_id = order_data["order_id"]

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(PaymentDB).where(PaymentDB.order_id == order_id))
        payment = result.scalar_one_or_none()

        if payment is None:
            session.add(PaymentDB(order_id=order_id, status="PROCESSED"))
            await session.commit()
            print(f"Płatność za zamówienie {order_id} przetworzona.", flush=True)
        else:
            print(f"Płatność za zamówienie {order_id} już istnieje, nie pobieram ponownie.", flush=True)
            if payment.status == "REFUNDED":
                return

    await publish_event("PaymentProcessed", {
        "order_id": order_id,
        "product_id": order_data["product_id"],
        "quantity": order_data["quantity"],
    })

async def refund_payment(order_id: int):
    async with AsyncSessionLocal() as session:
        result = await session.execute(select(PaymentDB).where(PaymentDB.order_id == order_id))
        payment = result.scalar_one_or_none()
        if payment is None:
            return

        if payment.status != "REFUNDED":
            payment.status = "REFUNDED"
            await session.commit()
            print(f"KOMPENSACJA: Zwrócono środki dla zamówienia {order_id}.", flush=True)
        else:
            print(f"Zwrot dla zamówienia {order_id} był już wykonany.", flush=True)

    await publish_event("PaymentRefunded", {"order_id": order_id})

async def consume_messages():
    connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("payment_events", durable=True)

        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                async with message.process():
                    data = json.loads(message.body)
                    event_name = data.get("event_name")

                if event_name == "ProcessPayment":
                    await process_payment(data)
                elif event_name == "RefundPayment":
                    print(f"Odmowa z magazynu dla zamówienia {data['order_id']}!")
                    await refund_payment(data["order_id"])