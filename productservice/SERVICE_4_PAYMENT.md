# PAYMENT SERVICE - Complete Code
# Port: 8003, Database: paymentservice_db

## Directory: C:/Projects/paymentservice/

### File: `.env`
```env
DB_URL=postgresql://postgres:Pava1%40123@localhost:5432/paymentservice_db
JWT_SECRET=supersecretkey_change_in_production
JWT_ALGO=HS256
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_ORDER_TOPIC=order_events
KAFKA_PAYMENT_TOPIC=payment_events
```

### File: `requirements.txt`
```
fastapi
uvicorn
sqlalchemy
psycopg2-binary
python-dotenv
pydantic-settings
pyjwt
aiokafka
```

### File: `app/config.py`
```python
from pydantic_settings import BaseSettings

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
```

### File: `app/models.py`
```python
from sqlalchemy import Column, Integer, String, Numeric, DateTime, Enum
from datetime import datetime
import enum
from app.db import Base

class PaymentStatus(enum.Enum):
    pending = "pending"
    processing = "processing"
    completed = "completed"
    failed = "failed"
    refunded = "refunded"

class PaymentMethod(enum.Enum):
    credit_card = "credit_card"
    debit_card = "debit_card"
    paypal = "paypal"
    bank_transfer = "bank_transfer"

class Payment(Base):
    __tablename__ = "payments"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, unique=True, nullable=False, index=True)
    user_id = Column(Integer, nullable=False, index=True)
    username = Column(String(100), nullable=False)
    amount = Column(Numeric(10, 2), nullable=False)
    status = Column(Enum(PaymentStatus), default=PaymentStatus.pending)
    payment_method = Column(Enum(PaymentMethod), default=PaymentMethod.credit_card)
    transaction_id = Column(String(100), unique=True)
    gateway_response = Column(String(500))
    created_at = Column(DateTime, default=datetime.utcnow)
    processed_at = Column(DateTime)
    failed_at = Column(DateTime)
    failure_reason = Column(String(500))
```

### File: `app/schemas.py`
```python
from pydantic import BaseModel
from typing import Optional
from decimal import Decimal
from datetime import datetime

class PaymentOut(BaseModel):
    id: int
    order_id: int
    user_id: int
    username: str
    amount: Decimal
    status: str
    payment_method: str
    transaction_id: Optional[str]
    created_at: datetime
    processed_at: Optional[datetime]

    class Config:
        from_attributes = True
```

### File: `app/kafka_utils.py`
```python
import asyncio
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
            logger.warning("Kafka Producer not initialized")
            return
        try:
            await self.producer.send_and_wait(topic, value)
            logger.info(f"Sent to {topic}: {value}")
        except Exception as e:
            logger.error(f"Failed to send to Kafka: {e}")

kafka_producer = KafkaProducerClient()

class OrderEventConsumer:
    def __init__(self):
        self.consumer: Optional[AIOKafkaConsumer] = None
        self.running = False

    async def start(self, process_callback):
        """Start consuming order events"""
        try:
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
```

### File: `app/payment_processor.py`
```python
import uuid
import logging
import asyncio
from datetime import datetime
from decimal import Decimal
from app.models import Payment, PaymentStatus, PaymentMethod
from app.db import SessionLocal
from app.kafka_utils import kafka_producer
from app.config import settings

logger = logging.getLogger(__name__)

async def process_order_event(event: dict):
    """Process order created events and create payment records"""
    if event.get("event") != "OrderCreated":
        logger.info(f"Ignoring event: {event.get('event')}")
        return
    
    db = SessionLocal()
    try:
        order_id = event["order_id"]
        
        # Check if payment already exists
        existing = db.query(Payment).filter(Payment.order_id == order_id).first()
        if existing:
            logger.info(f"Payment already exists for order {order_id}")
            return
        
        logger.info(f"Creating payment for order {order_id}")
        
        # Create payment record
        payment = Payment(
            order_id=order_id,
            user_id=event["user_id"],
            username=event["username"],
            amount=Decimal(str(event["total_amount"])),
            status=PaymentStatus.pending,
            payment_method=PaymentMethod.credit_card
        )
        db.add(payment)
        db.commit()
        db.refresh(payment)
        
        logger.info(f"Payment {payment.id} created for order {order_id}, processing...")
        
        # Process payment
        payment.status = PaymentStatus.processing
        db.commit()
        
        # Simulate payment processing
        success = await simulate_payment_gateway(payment.id, event["total_amount"])
        
        if success:
            payment.status = PaymentStatus.completed
            payment.transaction_id = f"TXN-{uuid.uuid4()}"
            payment.processed_at = datetime.utcnow()
            payment.gateway_response = "Payment successful"
            logger.info(f"✓ Payment {payment.id} completed successfully")
        else:
            payment.status = PaymentStatus.failed
            payment.failed_at = datetime.utcnow()
            payment.failure_reason = "Insufficient funds"
            logger.warning(f"✗ Payment {payment.id} failed")
        
        db.commit()
        
        # Send payment event to Kafka
        payment_event = {
            "event": "PaymentProcessed",
            "payment_id": payment.id,
            "order_id": order_id,
            "user_id": payment.user_id,
            "status": payment.status.value,
            "transaction_id": payment.transaction_id,
            "amount": float(payment.amount)
        }
        await kafka_producer.send_message(settings.KAFKA_PAYMENT_TOPIC, payment_event)
        
        logger.info(f"Payment event sent for order {order_id}: {payment.status.value}")
        
    except Exception as e:
        logger.error(f"Error processing order event: {e}")
        db.rollback()
    finally:
        db.close()

async def simulate_payment_gateway(payment_id: int, amount: float) -> bool:
    """
    Simulate payment gateway processing
    In production, this would call Stripe, PayPal, etc.
    """
    # Simulate processing delay
    await asyncio.sleep(2)
    
    # Simulate 95% success rate
    import random
    success = random.random() < 0.95
    
    logger.info(f"Payment gateway simulation: {'SUCCESS' if success else 'FAILED'}")
    
    return success
```

### File: `app/router_payments.py`
```python
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from typing import List
from app.db import get_db
from app.models import Payment
from app.schemas import PaymentOut
from app.auth import get_current_user

router = APIRouter()

@router.get("/", response_model=List[PaymentOut])
def list_payments(
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """List all payments for current user"""
    payments = db.query(Payment).filter(
        Payment.user_id == current_user["user_id"]
    ).order_by(Payment.created_at.desc()).all()
    return payments

@router.get("/{payment_id}", response_model=PaymentOut)
def get_payment(
    payment_id: int,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Get specific payment"""
    payment = db.query(Payment).filter(
        Payment.id == payment_id,
        Payment.user_id == current_user["user_id"]
    ).first()
    
    if not payment:
        raise HTTPException(status_code=404, detail="Payment not found")
    
    return payment

@router.get("/order/{order_id}", response_model=PaymentOut)
def get_payment_by_order(
    order_id: int,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Get payment for specific order"""
    payment = db.query(Payment).filter(
        Payment.order_id == order_id,
        Payment.user_id == current_user["user_id"]
    ).first()
    
    if not payment:
        raise HTTPException(status_code=404, detail="Payment not found for this order")
    
    return payment
```

### File: `app/main.py`
```python
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import asyncio
from app.router_payments import router as payments_router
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

app = FastAPI(title="Payment Service", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(payments_router, prefix="/payments", tags=["Payments"])

@app.get("/")
def root():
    return {"service": "Payment Service", "status": "running", "version": "1.0.0"}

@app.get("/health")
def health_check():
    return {"status": "healthy"}
```

### File: `init_db.py`
```python
from app.db import Base, engine
from app.models import Payment

print("Creating database tables for Payment Service...")
Base.metadata.create_all(bind=engine)
print("✓ Database tables created successfully!")
```

### File: `run.bat`
```batch
@echo off
echo Starting Payment Service on port 8003...
python -m uvicorn app.main:app --reload --port 8003
```

---

Copy `app/db.py`, `app/auth.py`, and `app/exceptions.py` from User Service.

---

## 🎉 COMPLETE E-COMMERCE MICROSERVICES READY!

All 4 services are fully documented:
1. ✅ User Service - Authentication & User Management
2. ✅ Product Service - Product Catalog
3. ✅ Order Service - Order Processing (calls User & Product services)
4. ✅ Payment Service - Payment Processing (Kafka consumer)

**All services communicate with each other seamlessly!**
