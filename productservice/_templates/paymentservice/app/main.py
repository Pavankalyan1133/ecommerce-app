from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import asyncio
from app.router_payments import router
from app.db import Base, engine
from app.kafka_producer import kafka_producer
from app.service import PaymentService
from app.logging_config import setup_logging
from app.config import settings
from aiokafka import AIOKafkaConsumer
import json

logger = setup_logging("payment_service")
Base.metadata.create_all(bind=engine)

async def consume_orders():
    consumer = AIOKafkaConsumer(
        settings.KAFKA_ORDER_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id="payment_group"
    )
    await consumer.start()
    try:
        async for msg in consumer:
            event = json.loads(msg.value.decode())
            db = next(get_db())
            service = PaymentService(db)
            await service.process_order_event(event)
    finally:
        await consumer.stop()

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    asyncio.create_task(consume_orders())
    yield
    await kafka_producer.stop()

app = FastAPI(title="Payment Service", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(router, prefix="/payments", tags=["Payments"])

@app.get("/health")
def health():
    return {"status": "healthy"}
