from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.router_orders import router
from app.db import Base, engine
from app.kafka_producer import kafka_producer
from app.logging_config import setup_logging

logger = setup_logging("order_service")
Base.metadata.create_all(bind=engine)

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    yield
    await kafka_producer.stop()

app = FastAPI(title="Order Service", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(router, prefix="/orders", tags=["Orders"])

@app.get("/health")
def health():
    return {"status": "healthy"}
