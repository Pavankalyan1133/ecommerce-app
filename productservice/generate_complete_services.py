import os

# Base paths
base_dir = "c:/Projects/productservice"
templates_dir = os.path.join(base_dir, "_templates")

def write_file(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)
    print(f"Created {path}")

# Common Files
db_code = """from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, declarative_base
from app.config import settings

engine = create_engine(settings.DB_URL)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
"""

auth_code = """import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from app.config import settings

security = HTTPBearer()

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    token = credentials.credentials
    try:
        payload = jwt.decode(token, settings.JWT_SECRET, algorithms=[settings.JWT_ALGO])
        return payload
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )
"""

# ---------------------------------------------------------
# USER SERVICE GENERATION
# ---------------------------------------------------------
user_main_code = """from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.router_users import router
from app.db import Base, engine
from app.kafka_producer import kafka_producer
from app.logging_config import setup_logging

logger = setup_logging("user_service")
Base.metadata.create_all(bind=engine)

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    yield
    await kafka_producer.stop()

app = FastAPI(title="User Service", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(router, prefix="/users", tags=["Users"])

@app.get("/health")
def health():
    return {"status": "healthy"}
"""

user_config_code = """from pydantic_settings import BaseSettings
class Settings(BaseSettings):
    DB_URL: str = "postgresql://postgres:Pava1%40123@localhost:5432/userservice_db"
    JWT_SECRET: str = "supersecretkey"
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "user_events"
    class Config:
        env_file = ".env"
settings = Settings()
"""

# ---------------------------------------------------------
# ORDER SERVICE GENERATION
# ---------------------------------------------------------
order_main_code = """from fastapi import FastAPI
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
"""

order_config_code = """from pydantic_settings import BaseSettings
class Settings(BaseSettings):
    DB_URL: str = "postgresql://postgres:Pava1%40123@localhost:5432/orderservice_db"
    JWT_SECRET: str = "supersecretkey"
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "order_events"
    PRODUCT_SERVICE_URL: str = "http://localhost:8001"
    class Config:
        env_file = ".env"
settings = Settings()
"""

# ---------------------------------------------------------
# PAYMENT SERVICE GENERATION
# ---------------------------------------------------------
payment_main_code = """from fastapi import FastAPI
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
"""

payment_config_code = """from pydantic_settings import BaseSettings
class Settings(BaseSettings):
    DB_URL: str = "postgresql://postgres:Pava1%40123@localhost:5432/paymentservice_db"
    JWT_SECRET: str = "supersecretkey"
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_ORDER_TOPIC: str = "order_events"
    KAFKA_PAYMENT_TOPIC: str = "payment_events"
    class Config:
        env_file = ".env"
settings = Settings()
"""

# Generate Files
# User Service
write_file(f"{templates_dir}/userservice/app/main.py", user_main_code)
write_file(f"{templates_dir}/userservice/app/config.py", user_config_code)
write_file(f"{templates_dir}/userservice/app/db.py", db_code)
write_file(f"{templates_dir}/userservice/app/auth.py", auth_code)

# Order Service
write_file(f"{templates_dir}/orderservice/app/main.py", order_main_code)
write_file(f"{templates_dir}/orderservice/app/config.py", order_config_code)
write_file(f"{templates_dir}/orderservice/app/db.py", db_code)
write_file(f"{templates_dir}/orderservice/app/auth.py", auth_code)

# Payment Service
write_file(f"{templates_dir}/paymentservice/app/main.py", payment_main_code)
write_file(f"{templates_dir}/paymentservice/app/config.py", payment_config_code)
write_file(f"{templates_dir}/paymentservice/app/db.py", db_code)
write_file(f"{templates_dir}/paymentservice/app/auth.py", auth_code)

print("✅ Complete service code generated in _templates!")
