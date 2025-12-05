from fastapi import FastAPI
from app.router_products import router as products_router
from app.router_auth import router as auth_router
from app.db import Base, engine

Base.metadata.create_all(bind=engine)

from contextlib import asynccontextmanager
from app.kafka_utils import kafka_producer

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    yield
    await kafka_producer.stop()

app = FastAPI(title="Product Service", lifespan=lifespan)

app.include_router(products_router, prefix="/products")
app.include_router(auth_router, prefix="/auth", tags=["Authentication"])

@app.get("/")
def root():
    return {"message": "Product Service Running"}
