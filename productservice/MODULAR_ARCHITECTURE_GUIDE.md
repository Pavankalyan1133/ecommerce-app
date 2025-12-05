# Modular Microservices Architecture (Repo-Service Pattern)

This guide provides the code for **User**, **Product**, **Order**, and **Payment** services using the **Repository-Service Pattern**.

## 📂 Common File Structure (For All Services)

```
servicename/
├─ app/
│  ├─ __init__.py
│  ├─ main.py            # App entry point, lifespan
│  ├─ config.py          # Settings & Env vars
│  ├─ db.py              # Database connection
│  ├─ models.py          # SQLAlchemy Models
│  ├─ schemas.py         # Pydantic Models
│  ├─ repo.py            # Data Access Layer (DB queries)
│  ├─ service.py         # Business Logic Layer
│  ├─ auth.py            # Authentication utils
│  ├─ router_*.py        # API Endpoints (Controllers)
│  ├─ kafka_producer.py  # Kafka Producer Wrapper
│  ├─ exceptions.py      # Custom Exceptions
│  └─ logging_config.py  # Logging Setup
├─ .env
├─ requirements.txt
└─ README.md
```

---

## 🛠️ Shared/Common Files

### `app/logging_config.py`
```python
import logging
import sys

def setup_logging(name: str):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    
    handler = logging.StreamHandler(sys.stdout)
    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger
```

### `app/kafka_producer.py`
```python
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
        self.producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        await self.producer.start()
        logger.info("Kafka Producer started")

    async def stop(self):
        if self.producer:
            await self.producer.stop()

    async def send_message(self, topic: str, value: Any):
        if not self.producer:
            raise RuntimeError("Kafka producer not initialized")
        await self.producer.send_and_wait(topic, value)

kafka_producer = KafkaProducerClient()
```

---

## 👤 1. User Service

### `app/repo.py`
```python
from sqlalchemy.orm import Session
from app.models import User
from app.schemas import UserCreate

class UserRepository:
    def __init__(self, db: Session):
        self.db = db

    def get_by_email(self, email: str) -> User | None:
        return self.db.query(User).filter(User.email == email).first()

    def get_by_username(self, username: str) -> User | None:
        return self.db.query(User).filter(User.username == username).first()

    def get_by_id(self, user_id: int) -> User | None:
        return self.db.query(User).filter(User.id == user_id).first()

    def create(self, user: User) -> User:
        self.db.add(user)
        self.db.commit()
        self.db.refresh(user)
        return user
```

### `app/service.py`
```python
from sqlalchemy.orm import Session
from app.repo import UserRepository
from app.schemas import UserCreate, UserLogin, Token
from app.models import User
from app.auth import hash_password, verify_password, create_access_token
from app.exceptions import UserExistsException, CredentialsException
from app.kafka_producer import kafka_producer
from app.config import settings

class UserService:
    def __init__(self, db: Session):
        self.repo = UserRepository(db)

    async def register_user(self, user_data: UserCreate) -> Token:
        if self.repo.get_by_email(user_data.email):
            raise UserExistsException("Email already registered")
        if self.repo.get_by_username(user_data.username):
            raise UserExistsException("Username already taken")

        new_user = User(
            email=user_data.email,
            username=user_data.username,
            full_name=user_data.full_name,
            hashed_password=hash_password(user_data.password)
        )
        created_user = self.repo.create(new_user)

        # Event
        await kafka_producer.send_message(settings.KAFKA_TOPIC, {
            "event": "UserCreated",
            "user_id": created_user.id,
            "email": created_user.email
        })

        token = create_access_token({"user_id": created_user.id, "username": created_user.username})
        return Token(access_token=token, token_type="bearer", user=created_user)

    def login_user(self, login_data: UserLogin) -> Token:
        user = self.repo.get_by_username(login_data.username)
        if not user or not verify_password(login_data.password, user.hashed_password):
            raise CredentialsException("Invalid credentials")
        
        token = create_access_token({"user_id": user.id, "username": user.username})
        return Token(access_token=token, token_type="bearer", user=user)
```

### `app/router_users.py`
```python
from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session
from app.db import get_db
from app.schemas import UserCreate, UserLogin, Token
from app.service import UserService

router = APIRouter()

@router.post("/register", response_model=Token)
async def register(user_data: UserCreate, db: Session = Depends(get_db)):
    service = UserService(db)
    return await service.register_user(user_data)

@router.post("/login", response_model=Token)
def login(user_data: UserLogin, db: Session = Depends(get_db)):
    service = UserService(db)
    return service.login_user(user_data)
```

---

## 📦 2. Product Service

### `app/repo.py`
```python
from sqlalchemy.orm import Session
from app.models import Product
from app.schemas import ProductCreate

class ProductRepository:
    def __init__(self, db: Session):
        self.db = db

    def create(self, product: Product) -> Product:
        self.db.add(product)
        self.db.commit()
        self.db.refresh(product)
        return product

    def get_by_id(self, product_id: int) -> Product | None:
        return self.db.query(Product).filter(Product.id == product_id).first()

    def list_all(self, skip: int = 0, limit: int = 100) -> list[Product]:
        return self.db.query(Product).offset(skip).limit(limit).all()
```

### `app/service.py`
```python
from sqlalchemy.orm import Session
from app.repo import ProductRepository
from app.schemas import ProductCreate
from app.models import Product
from app.kafka_producer import kafka_producer
from app.config import settings

class ProductService:
    def __init__(self, db: Session):
        self.repo = ProductRepository(db)

    async def create_product(self, data: ProductCreate, username: str) -> Product:
        new_product = Product(**data.dict(), created_by=username)
        product = self.repo.create(new_product)

        await kafka_producer.send_message(settings.KAFKA_TOPIC, {
            "event": "ProductCreated",
            "product_id": product.id,
            "name": product.name,
            "price": float(product.price)
        })
        return product

    def get_product(self, product_id: int) -> Product:
        return self.repo.get_by_id(product_id)
```

### `app/router_products.py`
```python
from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session
from app.db import get_db
from app.schemas import ProductCreate, ProductOut
from app.service import ProductService
from app.auth import get_current_user

router = APIRouter()

@router.post("/", response_model=ProductOut)
async def create_product(
    product: ProductCreate, 
    db: Session = Depends(get_db), 
    user: dict = Depends(get_current_user)
):
    service = ProductService(db)
    return await service.create_product(product, user["username"])
```

---

## 🛒 3. Order Service

### `app/repo.py`
```python
from sqlalchemy.orm import Session
from app.models import Order, OrderItem

class OrderRepository:
    def __init__(self, db: Session):
        self.db = db

    def create_order(self, order: Order) -> Order:
        self.db.add(order)
        self.db.commit()
        self.db.refresh(order)
        return order

    def add_items(self, items: list[OrderItem]):
        self.db.add_all(items)
        self.db.commit()
```

### `app/service.py`
```python
from sqlalchemy.orm import Session
from decimal import Decimal
from app.repo import OrderRepository
from app.models import Order, OrderItem, OrderStatus
from app.schemas import OrderCreate
from app.kafka_producer import kafka_producer
from app.config import settings
import httpx

class OrderService:
    def __init__(self, db: Session):
        self.repo = OrderRepository(db)

    async def create_order(self, order_data: OrderCreate, user_id: int, username: str, token: str):
        total_amount = Decimal(0)
        order_items = []

        # 1. Validate Products & Calculate Total (External Call)
        async with httpx.AsyncClient() as client:
            for item in order_data.items:
                resp = await client.get(
                    f"{settings.PRODUCT_SERVICE_URL}/products/{item.product_id}",
                    headers={"Authorization": f"Bearer {token}"}
                )
                if resp.status_code != 200:
                    raise Exception(f"Product {item.product_id} invalid")
                
                product = resp.json()
                price = Decimal(str(product["price"]))
                total_amount += price * item.quantity
                
                order_items.append(OrderItem(
                    product_id=item.product_id,
                    product_name=product["name"],
                    quantity=item.quantity,
                    price=price,
                    subtotal=price * item.quantity
                ))

        # 2. Create Order
        order = Order(
            user_id=user_id,
            username=username,
            total_amount=total_amount,
            status=OrderStatus.pending,
            shipping_address=order_data.shipping_address
        )
        created_order = self.repo.create_order(order)

        # 3. Add Items
        for item in order_items:
            item.order_id = created_order.id
        self.repo.add_items(order_items)

        # 4. Publish Event
        await kafka_producer.send_message(settings.KAFKA_TOPIC, {
            "event": "OrderCreated",
            "order_id": created_order.id,
            "total_amount": float(total_amount),
            "user_id": user_id
        })
        
        return created_order
```

---

## 💳 4. Payment Service

### `app/repo.py`
```python
from sqlalchemy.orm import Session
from app.models import Payment

class PaymentRepository:
    def __init__(self, db: Session):
        self.db = db

    def create(self, payment: Payment) -> Payment:
        self.db.add(payment)
        self.db.commit()
        self.db.refresh(payment)
        return payment
        
    def get_by_order_id(self, order_id: int) -> Payment | None:
        return self.db.query(Payment).filter(Payment.order_id == order_id).first()
```

### `app/service.py`
```python
from sqlalchemy.orm import Session
from app.repo import PaymentRepository
from app.models import Payment, PaymentStatus
from app.kafka_producer import kafka_producer
from app.config import settings
from decimal import Decimal

class PaymentService:
    def __init__(self, db: Session):
        self.repo = PaymentRepository(db)

    async def process_order_event(self, event: dict):
        if event["event"] != "OrderCreated":
            return

        # Check existing
        if self.repo.get_by_order_id(event["order_id"]):
            return

        # Create Payment
        payment = Payment(
            order_id=event["order_id"],
            user_id=event["user_id"],
            amount=Decimal(str(event["total_amount"])),
            status=PaymentStatus.processing
        )
        self.repo.create(payment)

        # Simulate Processing
        # ... logic ...
        payment.status = PaymentStatus.completed
        self.repo.create(payment) # Update

        # Publish Event
        await kafka_producer.send_message(settings.KAFKA_PAYMENT_TOPIC, {
            "event": "PaymentProcessed",
            "payment_id": payment.id,
            "order_id": payment.order_id,
            "status": "completed"
        })
```
