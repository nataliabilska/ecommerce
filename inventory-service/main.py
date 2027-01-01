from fastapi import FastAPI
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import select
import aio_pika
import json
import asyncio

from config import settings
from database import AsyncSessionLocal, engine

app = FastAPI(title="Inventory Service API")

class Base(DeclarativeBase):
    pass

class ProductDB(Base):
    __tablename__ = "products"
    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    name: Mapped[str]
    stock: Mapped[int]

class ReservationDB(Base):
    __tablename__ = "reservations"
    order_id: Mapped[int] = mapped_column(primary_key=True)
    reserved: Mapped[bool]

@app.on_event("startup")
async def startup():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    async with AsyncSessionLocal() as session:
        result = await session.execute(select(ProductDB).where(ProductDB.id == 1))
        if not result.scalar_one_or_none():
            session.add(ProductDB(id=1, name="Klawiatura Mechaniczna", stock=4))
            await session.commit()
            
    asyncio.create_task(consume_messages())

async def publish_event(event_name: str, payload: dict):
    queue_name = {
        "InventoryReserved": "order_status_events",
        "InventoryFailed": "order_status_events",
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

async def process_inventory(data: dict):
    order_id = data["order_id"]
    product_id = data["product_id"]
    quantity = data["quantity"]

    async with AsyncSessionLocal() as session:
        previous = await session.get(ReservationDB, order_id)

        if previous:
            reserved = previous.reserved
            print(f"Zamówienie {order_id} było już obsłużone, nie zmieniam stanu.", flush=True)
        else:
            result = await session.execute(
                select(ProductDB).where(ProductDB.id == product_id).with_for_update()
            )
            product = result.scalar_one_or_none()
            reserved = bool(product and product.stock >= quantity)
            if reserved:
                product.stock -= quantity
            session.add(ReservationDB(order_id=order_id, reserved=reserved))
            await session.commit()

    event_name = "InventoryReserved" if reserved else "InventoryFailed"
    await publish_event(event_name, {"order_id": order_id})

async def consume_messages():
    connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
    channel = await connection.channel()
    queue = await channel.declare_queue("inventory_events", durable=True)

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                data = json.loads(message.body)
                if data.get("event_name") == "ReserveStock":
                    await process_inventory(data)