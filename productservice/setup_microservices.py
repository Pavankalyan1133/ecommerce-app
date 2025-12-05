"""
Microservices Setup Script
Creates Order Service and Payment Service with inter-service communication
"""
import os
import sys

def create_directory(path):
    """Create directory if it doesn't exist"""
    os.makedirs(path, exist_ok=True)
    print(f"✓ Created: {path}")

def write_file(path, content):
    """Write content to file"""
    with open(path, 'w', encoding='utf-8') as f:
        f.write(content)
    print(f"✓ Created: {path}")

def setup_order_service():
    """Setup Order Service"""
    print("\n=== Setting up Order Service ===")
    
    base = "C:/Projects/orderservice"
    app = f"{base}/app"
    
    # Create directories
    create_directory(base)
    create_directory(app)
    
    # .env file
    env_content = """DB_URL=postgresql://postgres:Pava1%40123@localhost:5432/orderservice
JWT_SECRET=supersecretkey
JWT_ALGO=HS256
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=order_events
PRODUCT_SERVICE_URL=http://localhost:8000
"""
    write_file(f"{base}/.env", env_content)
    
    # requirements.txt
    requirements = """fastapi
uvicorn
sqlalchemy
psycopg2-binary
python-dotenv
pydantic-settings
pyjwt
aiokafka
httpx
"""
    write_file(f"{base}/requirements.txt", requirements)
    
    # app/__init__.py
    write_file(f"{app}/__init__.py", "")
    
    # app/config.py
    config = """from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    DB_URL: str
    JWT_SECRET: str
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "order_events"
    PRODUCT_SERVICE_URL: str = "http://localhost:8000"

    class Config:
        env_file = ".env"

settings = Settings()
"""
    write_file(f"{app}/config.py", config)
    
    # app/db.py
    db = """from sqlalchemy import create_engine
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
    write_file(f"{app}/db.py", db)
    
    # app/models.py
    models = """from sqlalchemy import Column, Integer, String, Numeric, DateTime, ForeignKey
from sqlalchemy.orm import relationship
from datetime import datetime
from app.db import Base

class Order(Base):
    __tablename__ = "orders"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(String(100), nullable=False)
    total_amount = Column(Numeric(10, 2), nullable=False)
    status = Column(String(50), default="pending")
    created_at = Column(DateTime, default=datetime.utcnow)
    
    items = relationship("OrderItem", back_populates="order", cascade="all, delete-orphan")

class OrderItem(Base):
    __tablename__ = "order_items"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, ForeignKey("orders.id"), nullable=False)
    product_id = Column(Integer, nullable=False)
    product_name = Column(String(200), nullable=False)
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(10, 2), nullable=False)
    
    order = relationship("Order", back_populates="items")
"""
    write_file(f"{app}/models.py", models)
    
    # app/schemas.py
    schemas = """from pydantic import BaseModel
from typing import List, Optional
from decimal import Decimal
from datetime import datetime

class OrderItemCreate(BaseModel):
    product_id: int
    quantity: int

class OrderItemOut(BaseModel):
    id: int
    product_id: int
    product_name: str
    quantity: int
    price: Decimal

    class Config:
        from_attributes = True

class OrderCreate(BaseModel):
    items: List[OrderItemCreate]

class OrderOut(BaseModel):
    id: int
    user_id: str
    total_amount: Decimal
    status: str
    created_at: datetime
    items: List[OrderItemOut]

    class Config:
        from_attributes = True
"""
    write_file(f"{app}/schemas.py", schemas)
    
    # app/exceptions.py
    exceptions = """from fastapi import HTTPException, status

class SecurityException(HTTPException):
    def __init__(self, status_code: int, detail: str, headers: dict = None):
        super().__init__(status_code=status_code, detail=detail, headers=headers)

class CredentialsException(SecurityException):
    def __init__(self, detail: str = "Could not validate credentials"):
        super().__init__(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=detail,
            headers={"WWW-Authenticate": "Bearer"},
        )

class TokenExpiredException(SecurityException):
    def __init__(self):
        super().__init__(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token has expired",
            headers={"WWW-Authenticate": "Bearer"},
        )

class ProductNotFoundException(HTTPException):
    def __init__(self, product_id: int):
        super().__init__(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product {product_id} not found"
        )
"""
    write_file(f"{app}/exceptions.py", exceptions)
    
    # app/auth.py
    auth = """from fastapi import Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import jwt
from app.config import settings
from app.exceptions import CredentialsException, TokenExpiredException

security = HTTPBearer()

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    token = credentials.credentials
    try:
        payload = jwt.decode(token, settings.JWT_SECRET, algorithms=[settings.JWT_ALGO])
        username: str = payload.get("sub")
        if username is None:
            raise CredentialsException(detail="Invalid token")
        return {"username": username}
    except jwt.ExpiredSignatureError:
        raise TokenExpiredException()
    except jwt.PyJWTError:
        raise CredentialsException()
"""
    write_file(f"{app}/auth.py", auth)
    
    # app/kafka_utils.py
    kafka = """import asyncio
import json
import logging
from typing import Any, Optional
from aiokafka import AIOKafkaProducer
from app.config import settings

logger = logging.getLogger(__name__)

class KafkaProducerClient:
    def __init__(self):
        self.producer: Optional[AIOKafkaProducer] = None

    async def start(self):
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            await self.producer.start()
            logger.info("Kafka Producer started")
        except Exception as e:
            logger.error(f"Failed to start Kafka Producer: {e}")
            self.producer = None

    async def stop(self):
        if self.producer:
            await self.producer.stop()
            logger.info("Kafka Producer stopped")

    async def send_message(self, topic: str, value: Any):
        if not self.producer:
            logger.warning("Kafka Producer is not initialized. Message not sent.")
            return
        try:
            await self.producer.send_and_wait(topic, value)
            logger.info(f"Message sent to topic {topic}: {value}")
        except Exception as e:
            logger.error(f"Failed to send message to Kafka: {e}")

kafka_producer = KafkaProducerClient()
"""
    write_file(f"{app}/kafka_utils.py", kafka)
    
    # app/product_client.py
    product_client = """import httpx
from app.config import settings
from app.exceptions import ProductNotFoundException

class ProductServiceClient:
    def __init__(self):
        self.base_url = settings.PRODUCT_SERVICE_URL
    
    async def get_product(self, product_id: int, token: str):
        \"\"\"Get product details from Product Service\"\"\"
        async with httpx.AsyncClient() as client:
            try:
                response = await client.get(
                    f"{self.base_url}/products/{product_id}",
                    headers={"Authorization": f"Bearer {token}"}
                )
                if response.status_code == 404:
                    raise ProductNotFoundException(product_id)
                response.raise_for_status()
                return response.json()
            except httpx.HTTPError as e:
                raise ProductNotFoundException(product_id)

product_service = ProductServiceClient()
"""
    write_file(f"{app}/product_client.py", product_client)
    
    # app/router_orders.py
    router_orders = """from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from app.db import get_db
from app.models import Order, OrderItem
from app.schemas import OrderCreate, OrderOut
from app.auth import get_current_user, security
from app.kafka_utils import kafka_producer
from app.product_client import product_service
from app.config import settings
from decimal import Decimal

router = APIRouter()

@router.post("/", response_model=OrderOut)
async def create_order(
    order_data: OrderCreate, 
    db: Session = Depends(get_db), 
    user: dict = Depends(get_current_user),
    credentials = Depends(security)
):
    \"\"\"Create a new order\"\"\"
    token = credentials.credentials
    total_amount = Decimal(0)
    order_items_data = []
    
    # Validate products and calculate total
    for item in order_data.items:
        product = await product_service.get_product(item.product_id, token)
        item_total = Decimal(str(product["price"])) * item.quantity
        total_amount += item_total
        
        order_items_data.append({
            "product_id": item.product_id,
            "product_name": product["name"],
            "quantity": item.quantity,
            "price": Decimal(str(product["price"]))
        })
    
    # Create order
    db_order = Order(
        user_id=user["username"],
        total_amount=total_amount,
        status="pending"
    )
    db.add(db_order)
    db.commit()
    db.refresh(db_order)
    
    # Create order items
    for item_data in order_items_data:
        order_item = OrderItem(order_id=db_order.id, **item_data)
        db.add(order_item)
    
    db.commit()
    db.refresh(db_order)
    
    # Send event to Kafka
    event = {
        "event": "OrderCreated",
        "order_id": db_order.id,
        "user_id": db_order.user_id,
        "total_amount": float(db_order.total_amount),
        "items": [{"product_id": i.product_id, "quantity": i.quantity} for i in db_order.items]
    }
    await kafka_producer.send_message(settings.KAFKA_TOPIC, event)
    
    return db_order

@router.get("/", response_model=list[OrderOut])
def list_orders(db: Session = Depends(get_db), user: dict = Depends(get_current_user)):
    \"\"\"List all orders for current user\"\"\"
    return db.query(Order).filter(Order.user_id == user["username"]).all()

@router.get("/{order_id}", response_model=OrderOut)
def get_order(order_id: int, db: Session = Depends(get_db), user: dict = Depends(get_current_user)):
    \"\"\"Get specific order\"\"\"
    order = db.query(Order).filter(Order.id == order_id, Order.user_id == user["username"]).first()
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    return order
"""
    write_file(f"{app}/router_orders.py", router_orders)
    
    # app/router_auth.py
    router_auth = """from fastapi import APIRouter
from datetime import datetime, timedelta
import jwt
from app.config import settings

router = APIRouter()

@router.post("/token")
def generate_test_token(username: str = "testuser"):
    \"\"\"Generate a test JWT token for API testing\"\"\"
    payload = {
        "sub": username,
        "exp": datetime.utcnow() + timedelta(hours=24)
    }
    token = jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGO)
    
    return {
        "access_token": token,
        "token_type": "bearer",
        "username": username,
        "expires_in": "24 hours"
    }
"""
    write_file(f"{app}/router_auth.py", router_auth)
    
    # app/main.py
    main = """from fastapi import FastAPI
from contextlib import asynccontextmanager
from app.router_orders import router as orders_router
from app.router_auth import router as auth_router
from app.db import Base, engine
from app.kafka_utils import kafka_producer

Base.metadata.create_all(bind=engine)

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    yield
    await kafka_producer.stop()

app = FastAPI(title="Order Service", lifespan=lifespan)

app.include_router(orders_router, prefix="/orders", tags=["Orders"])
app.include_router(auth_router, prefix="/auth", tags=["Authentication"])

@app.get("/")
def root():
    return {"message": "Order Service Running"}
"""
    write_file(f"{app}/main.py", main)
    
    # init_db.py
    init_db = """from app.db import Base, engine
from app.models import Order, OrderItem

print("Creating database tables...")
Base.metadata.create_all(bind=engine)
print("Database tables created successfully!")
"""
    write_file(f"{base}/init_db.py", init_db)
    
    # setup_postgres.sql
    setup_sql = """-- PostgreSQL Database Setup for Order Service
CREATE DATABASE orderservice;

\\c orderservice;

CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(100) NOT NULL,
    total_amount NUMERIC(10, 2) NOT NULL,
    status VARCHAR(50) DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE order_items (
    id SERIAL PRIMARY KEY,
    order_id INTEGER REFERENCES orders(id) ON DELETE CASCADE,
    product_id INTEGER NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    quantity INTEGER NOT NULL,
    price NUMERIC(10, 2) NOT NULL
);

CREATE INDEX idx_orders_user_id ON orders(user_id);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
"""
    write_file(f"{base}/setup_postgres.sql", setup_sql)
    
    # run.bat
    run_bat = """@echo off
python -m uvicorn app.main:app --reload --port 8001
"""
    write_file(f"{base}/run.bat", run_bat)
    
    print("\n✅ Order Service setup complete!")

def setup_payment_service():
    """Setup Payment Service"""
    print("\n=== Setting up Payment Service ===")
    
    base = "C:/Projects/paymentservice"
    app = f"{base}/app"
    
    # Create directories
    create_directory(base)
    create_directory(app)
    
    # .env file
    env_content = """DB_URL=postgresql://postgres:Pava1%40123@localhost:5432/paymentservice
JWT_SECRET=supersecretkey
JWT_ALGO=HS256
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_ORDER_TOPIC=order_events
KAFKA_PAYMENT_TOPIC=payment_events
"""
    write_file(f"{base}/.env", env_content)
    
    # requirements.txt
    requirements = """fastapi
uvicorn
sqlalchemy
psycopg2-binary
python-dotenv
pydantic-settings
pyjwt
aiokafka
"""
    write_file(f"{base}/requirements.txt", requirements)
    
    # app/__init__.py
    write_file(f"{app}/__init__.py", "")
    
    # app/config.py
    config = """from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    DB_URL: str
    JWT_SECRET: str
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_ORDER_TOPIC: str = "order_events"
    KAFKA_PAYMENT_TOPIC: str = "payment_events"

    class Config:
        env_file = ".env"

settings = Settings()
"""
    write_file(f"{app}/config.py", config)
    
    # app/db.py
    db = """from sqlalchemy import create_engine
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
    write_file(f"{app}/db.py", db)
    
    # app/models.py
    models = """from sqlalchemy import Column, Integer, String, Numeric, DateTime
from datetime import datetime
from app.db import Base

class Payment(Base):
    __tablename__ = "payments"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, nullable=False, unique=True)
    user_id = Column(String(100), nullable=False)
    amount = Column(Numeric(10, 2), nullable=False)
    status = Column(String(50), default="pending")  # pending, completed, failed
    payment_method = Column(String(50), default="credit_card")
    transaction_id = Column(String(100), unique=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    processed_at = Column(DateTime)
"""
    write_file(f"{app}/models.py", models)
    
    # app/schemas.py
    schemas = """from pydantic import BaseModel
from typing import Optional
from decimal import Decimal
from datetime import datetime

class PaymentCreate(BaseModel):
    order_id: int
    amount: Decimal
    payment_method: str = "credit_card"

class PaymentOut(BaseModel):
    id: int
    order_id: int
    user_id: str
    amount: Decimal
    status: str
    payment_method: str
    transaction_id: Optional[str]
    created_at: datetime
    processed_at: Optional[datetime]

    class Config:
        from_attributes = True
"""
    write_file(f"{app}/schemas.py", schemas)
    
    # app/exceptions.py
    exceptions = """from fastapi import HTTPException, status

class SecurityException(HTTPException):
    def __init__(self, status_code: int, detail: str, headers: dict = None):
        super().__init__(status_code=status_code, detail=detail, headers=headers)

class CredentialsException(SecurityException):
    def __init__(self, detail: str = "Could not validate credentials"):
        super().__init__(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=detail,
            headers={"WWW-Authenticate": "Bearer"},
        )

class TokenExpiredException(SecurityException):
    def __init__(self):
        super().__init__(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token has expired",
            headers={"WWW-Authenticate": "Bearer"},
        )
"""
    write_file(f"{app}/exceptions.py", exceptions)
    
    # app/auth.py
    auth = """from fastapi import Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import jwt
from app.config import settings
from app.exceptions import CredentialsException, TokenExpiredException

security = HTTPBearer()

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    token = credentials.credentials
    try:
        payload = jwt.decode(token, settings.JWT_SECRET, algorithms=[settings.JWT_ALGO])
        username: str = payload.get("sub")
        if username is None:
            raise CredentialsException(detail="Invalid token")
        return {"username": username}
    except jwt.ExpiredSignatureError:
        raise TokenExpiredException()
    except jwt.PyJWTError:
        raise CredentialsException()
"""
    write_file(f"{app}/auth.py", auth)
    
    # app/kafka_utils.py
    kafka = """import asyncio
import json
import logging
from typing import Any, Optional
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from app.config import settings

logger = logging.getLogger(__name__)

class KafkaProducerClient:
    def __init__(self):
        self.producer: Optional[AIOKafkaProducer] = None

    async def start(self):
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            await self.producer.start()
            logger.info("Kafka Producer started")
        except Exception as e:
            logger.error(f"Failed to start Kafka Producer: {e}")
            self.producer = None

    async def stop(self):
        if self.producer:
            await self.producer.stop()
            logger.info("Kafka Producer stopped")

    async def send_message(self, topic: str, value: Any):
        if not self.producer:
            logger.warning("Kafka Producer is not initialized. Message not sent.")
            return
        try:
            await self.producer.send_and_wait(topic, value)
            logger.info(f"Message sent to topic {topic}: {value}")
        except Exception as e:
            logger.error(f"Failed to send message to Kafka: {e}")

kafka_producer = KafkaProducerClient()

class OrderEventConsumer:
    def __init__(self):
        self.consumer: Optional[AIOKafkaConsumer] = None
        self.running = False

    async def start(self, process_callback):
        \"\"\"Start consuming order events\"\"\"
        self.consumer = AIOKafkaConsumer(
            settings.KAFKA_ORDER_TOPIC,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id="payment_service_group",
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            auto_offset_reset="earliest"
        )
        await self.consumer.start()
        self.running = True
        logger.info(f"Kafka Consumer started for topic {settings.KAFKA_ORDER_TOPIC}")
        
        try:
            async for msg in self.consumer:
                if not self.running:
                    break
                logger.info(f"Received order event: {msg.value}")
                await process_callback(msg.value)
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            logger.info("Consumer loop finished")

    async def stop(self):
        self.running = False
        if self.consumer:
            await self.consumer.stop()
            logger.info("Kafka Consumer stopped")

order_consumer = OrderEventConsumer()
"""
    write_file(f"{app}/kafka_utils.py", kafka)
    
    # app/payment_processor.py
    payment_processor = """import uuid
import logging
from datetime import datetime
from decimal import Decimal
from sqlalchemy.orm import Session
from app.models import Payment
from app.db import SessionLocal
from app.kafka_utils import kafka_producer
from app.config import settings

logger = logging.getLogger(__name__)

async def process_order_event(event: dict):
    \"\"\"Process order created events and create payment records\"\"\"
    if event.get("event") != "OrderCreated":
        return
    
    db = SessionLocal()
    try:
        order_id = event["order_id"]
        
        # Check if payment already exists
        existing = db.query(Payment).filter(Payment.order_id == order_id).first()
        if existing:
            logger.info(f"Payment already exists for order {order_id}")
            return
        
        # Create payment record
        payment = Payment(
            order_id=order_id,
            user_id=event["user_id"],
            amount=Decimal(str(event["total_amount"])),
            status="pending",
            payment_method="credit_card"
        )
        db.add(payment)
        db.commit()
        db.refresh(payment)
        
        logger.info(f"Payment {payment.id} created for order {order_id}")
        
        # Simulate payment processing
        success = await simulate_payment_processing(payment.id)
        
        if success:
            payment.status = "completed"
            payment.transaction_id = f"TXN-{uuid.uuid4()}"
            payment.processed_at = datetime.utcnow()
        else:
            payment.status = "failed"
        
        db.commit()
        
        # Send payment event to Kafka
        payment_event = {
            "event": "PaymentProcessed",
            "payment_id": payment.id,
            "order_id": order_id,
            "status": payment.status,
            "transaction_id": payment.transaction_id
        }
        await kafka_producer.send_message(settings.KAFKA_PAYMENT_TOPIC, payment_event)
        
        logger.info(f"Payment {payment.id} processed: {payment.status}")
        
    except Exception as e:
        logger.error(f"Error processing order event: {e}")
        db.rollback()
    finally:
        db.close()

async def simulate_payment_processing(payment_id: int) -> bool:
    \"\"\"Simulate payment processing (always succeeds in this example)\"\"\"
    import asyncio
    await asyncio.sleep(1)  # Simulate processing delay
    return True  # In real world, this would call payment gateway
"""
    write_file(f"{app}/payment_processor.py", payment_processor)
    
    # app/router_payments.py
    router_payments = """from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from app.db import get_db
from app.models import Payment
from app.schemas import PaymentOut
from app.auth import get_current_user

router = APIRouter()

@router.get("/", response_model=list[PaymentOut])
def list_payments(db: Session = Depends(get_db), user: dict = Depends(get_current_user)):
    \"\"\"List all payments for current user\"\"\"
    return db.query(Payment).filter(Payment.user_id == user["username"]).all()

@router.get("/{payment_id}", response_model=PaymentOut)
def get_payment(payment_id: int, db: Session = Depends(get_db), user: dict = Depends(get_current_user)):
    \"\"\"Get specific payment\"\"\"
    payment = db.query(Payment).filter(Payment.id == payment_id, Payment.user_id == user["username"]).first()
    if not payment:
        raise HTTPException(status_code=404, detail="Payment not found")
    return payment

@router.get("/order/{order_id}", response_model=PaymentOut)
def get_payment_by_order(order_id: int, db: Session = Depends(get_db), user: dict = Depends(get_current_user)):
    \"\"\"Get payment for specific order\"\"\"
    payment = db.query(Payment).filter(Payment.order_id == order_id, Payment.user_id == user["username"]).first()
    if not payment:
        raise HTTPException(status_code=404, detail="Payment not found for this order")
    return payment
"""
    write_file(f"{app}/router_payments.py", router_payments)
    
    # app/router_auth.py
    router_auth = """from fastapi import APIRouter
from datetime import datetime, timedelta
import jwt
from app.config import settings

router = APIRouter()

@router.post("/token")
def generate_test_token(username: str = "testuser"):
    \"\"\"Generate a test JWT token for API testing\"\"\"
    payload = {
        "sub": username,
        "exp": datetime.utcnow() + timedelta(hours=24)
    }
    token = jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGO)
    
    return {
        "access_token": token,
        "token_type": "bearer",
        "username": username,
        "expires_in": "24 hours"
    }
"""
    write_file(f"{app}/router_auth.py", router_auth)
    
    # app/main.py
    main = """from fastapi import FastAPI
from contextlib import asynccontextmanager
import asyncio
from app.router_payments import router as payments_router
from app.router_auth import router as auth_router
from app.db import Base, engine
from app.kafka_utils import kafka_producer, order_consumer
from app.payment_processor import process_order_event

Base.metadata.create_all(bind=engine)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start Kafka producer
    await kafka_producer.start()
    
    # Start Kafka consumer in background
    asyncio.create_task(order_consumer.start(process_order_event))
    
    yield
    
    # Cleanup
    await order_consumer.stop()
    await kafka_producer.stop()

app = FastAPI(title="Payment Service", lifespan=lifespan)

app.include_router(payments_router, prefix="/payments", tags=["Payments"])
app.include_router(auth_router, prefix="/auth", tags=["Authentication"])

@app.get("/")
def root():
    return {"message": "Payment Service Running"}
"""
    write_file(f"{app}/main.py", main)
    
    # init_db.py
    init_db = """from app.db import Base, engine
from app.models import Payment

print("Creating database tables...")
Base.metadata.create_all(bind=engine)
print("Database tables created successfully!")
"""
    write_file(f"{base}/init_db.py", init_db)
    
    # setup_postgres.sql
    setup_sql = """-- PostgreSQL Database Setup for Payment Service
CREATE DATABASE paymentservice;

\\c paymentservice;

CREATE TABLE payments (
    id SERIAL PRIMARY KEY,
    order_id INTEGER UNIQUE NOT NULL,
    user_id VARCHAR(100) NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    status VARCHAR(50) DEFAULT 'pending',
    payment_method VARCHAR(50) DEFAULT 'credit_card',
    transaction_id VARCHAR(100) UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP
);

CREATE INDEX idx_payments_user_id ON payments(user_id);
CREATE INDEX idx_payments_order_id ON payments(order_id);
"""
    write_file(f"{base}/setup_postgres.sql", setup_sql)
    
    # run.bat
    run_bat = """@echo off
python -m uvicorn app.main:app --reload --port 8002
"""
    write_file(f"{base}/run.bat", run_bat)
    
    print("\n✅ Payment Service setup complete!")

def update_product_service():
    """Add GET endpoint for single product in Product Service"""
    print("\n=== Updating Product Service ===")
    
    router_products_addition = """

@router.get("/{product_id}", response_model=ProductOut)
def get_product(product_id: int, db: Session = Depends(get_db)):
    \"\"\"Get a single product by ID\"\"\"
    product = db.query(Product).filter(Product.id == product_id).first()
    if not product:
        raise HTTPException(status_code=404, detail="Product not found")
    return product
"""
    
    print("✓ Add the following to c:/Projects/productservice/app/router_products.py:")
    print(router_products_addition)
    print("\n✅ Product Service update instructions provided!")

def main():
    print("=" * 60)
    print("MICROSERVICES SETUP SCRIPT")
    print("=" * 60)
    
    try:
        setup_order_service()
        setup_payment_service()
        update_product_service()
        
        print("\n" + "=" * 60)
        print("✅ ALL SERVICES CREATED SUCCESSFULLY!")
        print("=" * 60)
        
        print("\n📋 NEXT STEPS:")
        print("\n1. Create PostgreSQL databases:")
        print("   - Run setup_postgres.sql in orderservice")
        print("   - Run setup_postgres.sql in paymentservice")
        
        print("\n2. Install dependencies for each service:")
        print("   cd C:/Projects/orderservice")
        print("   pip install -r requirements.txt")
        print("   cd C:/Projects/paymentservice")
        print("   pip install -r requirements.txt")
        
        print("\n3. Start Kafka (if not running)")
        
        print("\n4. Run the services:")
        print("   - Product Service (port 8000): cd C:/Projects/productservice && run.bat")
        print("   - Order Service (port 8001): cd C:/Projects/orderservice && run.bat")
        print("   - Payment Service (port 8002): cd C:/Projects/paymentservice && run.bat")
        
        print("\n5. Test the flow:")
        print("   - Create a product in Product Service (http://localhost:8000/docs)")
        print("   - Create an order in Order Service (http://localhost:8001/docs)")
        print("   - Check payment in Payment Service (http://localhost:8002/docs)")
        
        print("\n📚 ARCHITECTURE:")
        print("   Product Service → Order Service → Payment Service")
        print("   (HTTP)            (Kafka Events)")
        
    except Exception as e:
        print(f"\n❌ Error: {e}")
        return 1
    
    return 0

if __name__ == "__main__":
    sys.exit(main())
"""
<parameter name="Complexity">8
