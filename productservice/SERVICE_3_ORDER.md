# ORDER SERVICE - Complete Code
# Port: 8002, Database: orderservice_db

## Directory: C:/Projects/orderservice/

### File: `.env`
```env
DB_URL=postgresql://postgres:Pava1%40123@localhost:5432/orderservice_db
JWT_SECRET=supersecretkey_change_in_production
JWT_ALGO=HS256
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=order_events
USER_SERVICE_URL=http://localhost:8000
PRODUCT_SERVICE_URL=http://localhost:8001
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
httpx
```

### File: `app/config.py`
```python
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    DB_URL: str
    JWT_SECRET: str
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "order_events"
    USER_SERVICE_URL: str = "http://localhost:8000"
    PRODUCT_SERVICE_URL: str = "http://localhost:8001"

    class Config:
        env_file = ".env"

settings = Settings()
```

### File: `app/models.py`
```python
from sqlalchemy import Column, Integer, String, Numeric, DateTime, ForeignKey, Enum
from sqlalchemy.orm import relationship
from datetime import datetime
import enum
from app.db import Base

class OrderStatus(enum.Enum):
    pending = "pending"
    confirmed = "confirmed"
    processing = "processing"
    shipped = "shipped"
    delivered = "delivered"
    cancelled = "cancelled"

class Order(Base):
    __tablename__ = "orders"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, nullable=False, index=True)
    username = Column(String(100), nullable=False)
    total_amount = Column(Numeric(10, 2), nullable=False)
    status = Column(Enum(OrderStatus), default=OrderStatus.pending)
    shipping_address = Column(String(500))
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    items = relationship("OrderItem", back_populates="order", cascade="all, delete-orphan")

class OrderItem(Base):
    __tablename__ = "order_items"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, ForeignKey("orders.id"), nullable=False)
    product_id = Column(Integer, nullable=False)
    product_name = Column(String(200), nullable=False)
    product_sku = Column(String(100))
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(10, 2), nullable=False)
    subtotal = Column(Numeric(10, 2), nullable=False)
    
    order = relationship("Order", back_populates="items")
```

### File: `app/schemas.py`
```python
from pydantic import BaseModel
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
    product_sku: Optional[str]
    quantity: int
    price: Decimal
    subtotal: Decimal

    class Config:
        from_attributes = True

class OrderCreate(BaseModel):
    items: List[OrderItemCreate]
    shipping_address: Optional[str] = None

class OrderOut(BaseModel):
    id: int
    user_id: int
    username: str
    total_amount: Decimal
    status: str
    shipping_address: Optional[str]
    items: List[OrderItemOut]
    created_at: datetime

    class Config:
        from_attributes = True
```

### File: `app/service_clients.py`
```python
import httpx
from typing import Optional
from fastapi import HTTPException
from app.config import settings

class UserServiceClient:
    """HTTP client for User Service"""
    
    @staticmethod
    async def get_user(user_id: int, token: str) -> Optional[dict]:
        """Get user details from User Service"""
        async with httpx.AsyncClient() as client:
            try:
                response = await client.get(
                    f"{settings.USER_SERVICE_URL}/users/{user_id}",
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=5.0
                )
                if response.status_code == 404:
                    return None
                response.raise_for_status()
                return response.json()
            except httpx.HTTPError as e:
                raise HTTPException(
                    status_code=503,
                    detail=f"User Service unavailable: {str(e)}"
                )

class ProductServiceClient:
    """HTTP client for Product Service"""
    
    @staticmethod
    async def get_product(product_id: int, token: str) -> Optional[dict]:
        """Get product details from Product Service"""
        async with httpx.AsyncClient() as client:
            try:
                response = await client.get(
                    f"{settings.PRODUCT_SERVICE_URL}/products/{product_id}",
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=5.0
                )
                if response.status_code == 404:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Product {product_id} not found"
                    )
                response.raise_for_status()
                return response.json()
            except httpx.HTTPError as e:
                raise HTTPException(
                    status_code=503,
                    detail=f"Product Service unavailable: {str(e)}"
                )
    
    @staticmethod
    async def reduce_product_stock(product_id: int, quantity: int, token: str):
        """Reduce product stock"""
        async with httpx.AsyncClient() as client:
            try:
                response = await client.post(
                    f"{settings.PRODUCT_SERVICE_URL}/products/{product_id}/reduce-stock",
                    params={"quantity": quantity},
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=5.0
                )
                response.raise_for_status()
                return response.json()
            except httpx.HTTPError as e:
                raise HTTPException(
                    status_code=400,
                    detail=f"Failed to reduce stock: {str(e)}"
                )

user_service = UserServiceClient()
product_service = ProductServiceClient()
```

### File: `app/router_orders.py`
```python
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from typing import List
from decimal import Decimal
from app.db import get_db
from app.models import Order, OrderItem, OrderStatus
from app.schemas import OrderCreate, OrderOut
from app.auth import get_current_user, security
from app.service_clients import product_service, user_service
from app.kafka_utils import kafka_producer
from app.config import settings

router = APIRouter()

@router.post("/", response_model=OrderOut)
async def create_order(
    order_data: OrderCreate,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user),
    credentials = Depends(security)
):
    """Create a new order"""
    token = credentials.credentials
    user_id = current_user["user_id"]
    username = current_user["username"]
    
    # Validate user exists (optional, already validated by token)
    user = await user_service.get_user(user_id, token)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    # Validate products and calculate totals
    total_amount = Decimal(0)
    order_items_data = []
    
    for item in order_data.items:
        # Get product details from Product Service
        product = await product_service.get_product(item.product_id, token)
        
        # Check stock
        if product["stock"] < item.quantity:
            raise HTTPException(
                status_code=400,
                detail=f"Insufficient stock for {product['name']}"
            )
        
        price = Decimal(str(product["price"]))
        subtotal = price * item.quantity
        total_amount += subtotal
        
        order_items_data.append({
            "product_id": item.product_id,
            "product_name": product["name"],
            "product_sku": product.get("sku"),
            "quantity": item.quantity,
            "price": price,
            "subtotal": subtotal
        })
    
    # Create order
    db_order = Order(
        user_id=user_id,
        username=username,
        total_amount=total_amount,
        shipping_address=order_data.shipping_address,
        status=OrderStatus.pending
    )
    db.add(db_order)
    db.commit()
    db.refresh(db_order)
    
    # Create order items and reduce stock
    for item_data in order_items_data:
        order_item = OrderItem(order_id=db_order.id, **item_data)
        db.add(order_item)
        
        # Reduce product stock
        await product_service.reduce_product_stock(
            item_data["product_id"],
            item_data["quantity"],
            token
        )
    
    db.commit()
    db.refresh(db_order)
    
    # Send Kafka event
    event = {
        "event": "OrderCreated",
        "order_id": db_order.id,
        "user_id": db_order.user_id,
        "username": db_order.username,
        "total_amount": float(db_order.total_amount),
        "items": [
            {
                "product_id": i.product_id,
                "product_name": i.product_name,
                "quantity": i.quantity,
                "price": float(i.price)
            }
            for i in db_order.items
        ]
    }
    await kafka_producer.send_message(settings.KAFKA_TOPIC, event)
    
    return db_order

@router.get("/", response_model=List[OrderOut])
def list_orders(
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """List all orders for current user"""
    orders = db.query(Order).filter(
        Order.user_id == current_user["user_id"]
    ).order_by(Order.created_at.desc()).all()
    return orders

@router.get("/{order_id}", response_model=OrderOut)
def get_order(
    order_id: int,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Get specific order"""
    order = db.query(Order).filter(
        Order.id == order_id,
        Order.user_id == current_user["user_id"]
    ).first()
    
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    
    return order

@router.put("/{order_id}/status")
async def update_order_status(
    order_id: int,
    status: str,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Update order status"""
    order = db.query(Order).filter(Order.id == order_id).first()
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    
    try:
        order.status = OrderStatus[status]
        db.commit()
        
        # Send Kafka event
        event = {
            "event": "OrderStatusChanged",
            "order_id": order.id,
            "old_status": order.status.value,
            "new_status": status,
            "updated_by": current_user["username"]
        }
        await kafka_producer.send_message(settings.KAFKA_TOPIC, event)
        
        return {"message": "Order status updated", "status": status}
    except KeyError:
        raise HTTPException(status_code=400, detail="Invalid status")
```

### File: `app/main.py`
```python
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.router_orders import router as orders_router
from app.db import Base, engine
from app.kafka_utils import kafka_producer

Base.metadata.create_all(bind=engine)

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    yield
    await kafka_producer.stop()

app = FastAPI(title="Order Service", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(orders_router, prefix="/orders", tags=["Orders"])

@app.get("/")
def root():
    return {"service": "Order Service", "status": "running", "version": "1.0.0"}

@app.get("/health")
def health_check():
    return {"status": "healthy"}
```

### File: `init_db.py`
```python
from app.db import Base, engine
from app.models import Order, OrderItem

print("Creating database tables for Order Service...")
Base.metadata.create_all(bind=engine)
print("✓ Database tables created successfully!")
```

### File: `run.bat`
```batch
@echo off
echo Starting Order Service on port 8002...
python -m uvicorn app.main:app --reload --port 8002
```

---

Copy `app/db.py`, `app/auth.py`, `app/kafka_utils.py`, and `app/exceptions.py` from User Service.
