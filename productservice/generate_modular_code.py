import os

# Base paths
base_dir = "c:/Projects/productservice"
templates_dir = os.path.join(base_dir, "_templates")

# Common file content
logging_config_code = """import logging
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
"""

kafka_producer_code = """import json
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
"""

# ---------------------------------------------------------
# PRODUCT SERVICE (Refactoring existing)
# ---------------------------------------------------------
product_repo_code = """from sqlalchemy.orm import Session
from app.models import Product
from typing import List, Optional

class ProductRepository:
    def __init__(self, db: Session):
        self.db = db

    def create(self, product: Product) -> Product:
        self.db.add(product)
        self.db.commit()
        self.db.refresh(product)
        return product

    def get_by_id(self, product_id: int) -> Optional[Product]:
        return self.db.query(Product).filter(Product.id == product_id).first()

    def list_all(self, skip: int = 0, limit: int = 100) -> List[Product]:
        return self.db.query(Product).offset(skip).limit(limit).all()

    def update(self, product: Product) -> Product:
        self.db.commit()
        self.db.refresh(product)
        return product
"""

product_service_code = """from sqlalchemy.orm import Session
from app.repo import ProductRepository
from app.schemas import ProductCreate, ProductUpdate
from app.models import Product
from app.kafka_producer import kafka_producer
from app.config import settings
from fastapi import HTTPException

class ProductService:
    def __init__(self, db: Session):
        self.repo = ProductRepository(db)

    async def create_product(self, data: ProductCreate, username: str) -> Product:
        new_product = Product(**data.dict(), created_by=username)
        product = self.repo.create(new_product)

        # Service-to-Service Communication (Event)
        await kafka_producer.send_message(settings.KAFKA_TOPIC, {
            "event": "ProductCreated",
            "product_id": product.id,
            "name": product.name,
            "price": float(product.price),
            "created_by": username
        })
        return product

    def get_product(self, product_id: int) -> Product:
        product = self.repo.get_by_id(product_id)
        if not product:
            raise HTTPException(status_code=404, detail="Product not found")
        return product

    def list_products(self, skip: int = 0, limit: int = 100):
        return self.repo.list_all(skip, limit)
        
    async def reduce_stock(self, product_id: int, quantity: int) -> Product:
        product = self.get_product(product_id)
        if product.stock < quantity:
            raise HTTPException(status_code=400, detail="Insufficient stock")
        
        product.stock -= quantity
        return self.repo.update(product)
"""

product_router_code = """from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from typing import List
from app.db import get_db
from app.schemas import ProductCreate, ProductOut
from app.service import ProductService
from app.auth import get_current_user

router = APIRouter()

def get_service(db: Session = Depends(get_db)) -> ProductService:
    return ProductService(db)

@router.post("/", response_model=ProductOut)
async def create_product(
    product: ProductCreate, 
    service: ProductService = Depends(get_service),
    user: dict = Depends(get_current_user)
):
    return await service.create_product(product, user["username"])

@router.get("/", response_model=List[ProductOut])
def list_products(
    skip: int = 0, 
    limit: int = 100, 
    service: ProductService = Depends(get_service)
):
    return service.list_products(skip, limit)

@router.get("/{product_id}", response_model=ProductOut)
def get_product(
    product_id: int, 
    service: ProductService = Depends(get_service)
):
    return service.get_product(product_id)

@router.post("/{product_id}/reduce-stock")
async def reduce_stock(
    product_id: int, 
    quantity: int, 
    service: ProductService = Depends(get_service)
):
    result = await service.reduce_stock(product_id, quantity)
    return {"message": "Stock updated", "new_stock": result.stock}
"""

# ---------------------------------------------------------
# USER SERVICE
# ---------------------------------------------------------
user_repo_code = """from sqlalchemy.orm import Session
from app.models import User
from typing import Optional

class UserRepository:
    def __init__(self, db: Session):
        self.db = db

    def get_by_email(self, email: str) -> Optional[User]:
        return self.db.query(User).filter(User.email == email).first()

    def get_by_username(self, username: str) -> Optional[User]:
        return self.db.query(User).filter(User.username == username).first()

    def get_by_id(self, user_id: int) -> Optional[User]:
        return self.db.query(User).filter(User.id == user_id).first()

    def create(self, user: User) -> User:
        self.db.add(user)
        self.db.commit()
        self.db.refresh(user)
        return user
"""

user_service_code = """from sqlalchemy.orm import Session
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
        
    def get_user(self, user_id: int) -> User:
        return self.repo.get_by_id(user_id)
"""

user_router_code = """from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from app.db import get_db
from app.schemas import UserCreate, UserLogin, Token, UserOut
from app.service import UserService
from app.auth import get_current_user

router = APIRouter()

def get_service(db: Session = Depends(get_db)) -> UserService:
    return UserService(db)

@router.post("/register", response_model=Token)
async def register(user_data: UserCreate, service: UserService = Depends(get_service)):
    return await service.register_user(user_data)

@router.post("/login", response_model=Token)
def login(user_data: UserLogin, service: UserService = Depends(get_service)):
    return service.login_user(user_data)

@router.get("/{user_id}", response_model=UserOut)
def get_user(user_id: int, service: UserService = Depends(get_service)):
    user = service.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user
"""

# ---------------------------------------------------------
# ORDER SERVICE
# ---------------------------------------------------------
order_repo_code = """from sqlalchemy.orm import Session
from app.models import Order, OrderItem
from typing import List

class OrderRepository:
    def __init__(self, db: Session):
        self.db = db

    def create_order(self, order: Order) -> Order:
        self.db.add(order)
        self.db.commit()
        self.db.refresh(order)
        return order

    def add_items(self, items: List[OrderItem]):
        self.db.add_all(items)
        self.db.commit()
        
    def get_by_user(self, user_id: int) -> List[Order]:
        return self.db.query(Order).filter(Order.user_id == user_id).all()
        
    def get_by_id(self, order_id: int) -> Order:
        return self.db.query(Order).filter(Order.id == order_id).first()
"""

order_service_code = """from sqlalchemy.orm import Session
from decimal import Decimal
from app.repo import OrderRepository
from app.models import Order, OrderItem, OrderStatus
from app.schemas import OrderCreate
from app.kafka_producer import kafka_producer
from app.config import settings
import httpx
from fastapi import HTTPException

class OrderService:
    def __init__(self, db: Session):
        self.repo = OrderRepository(db)

    async def create_order(self, order_data: OrderCreate, user_id: int, username: str, token: str):
        total_amount = Decimal(0)
        order_items = []

        # Service-to-Service: Call Product Service
        async with httpx.AsyncClient() as client:
            for item in order_data.items:
                # 1. Get Product Details
                resp = await client.get(
                    f"{settings.PRODUCT_SERVICE_URL}/products/{item.product_id}",
                    headers={"Authorization": f"Bearer {token}"}
                )
                if resp.status_code != 200:
                    raise HTTPException(status_code=400, detail=f"Product {item.product_id} invalid")
                
                product = resp.json()
                price = Decimal(str(product["price"]))
                
                # 2. Reduce Stock
                stock_resp = await client.post(
                    f"{settings.PRODUCT_SERVICE_URL}/products/{item.product_id}/reduce-stock",
                    params={"quantity": item.quantity},
                    headers={"Authorization": f"Bearer {token}"}
                )
                if stock_resp.status_code != 200:
                     raise HTTPException(status_code=400, detail=f"Insufficient stock for {product['name']}")

                total_amount += price * item.quantity
                
                order_items.append(OrderItem(
                    product_id=item.product_id,
                    product_name=product["name"],
                    quantity=item.quantity,
                    price=price,
                    subtotal=price * item.quantity
                ))

        # Create Order
        order = Order(
            user_id=user_id,
            username=username,
            total_amount=total_amount,
            status=OrderStatus.pending,
            shipping_address=order_data.shipping_address
        )
        created_order = self.repo.create_order(order)

        for item in order_items:
            item.order_id = created_order.id
        self.repo.add_items(order_items)

        # Service-to-Service: Publish Event for Payment Service
        await kafka_producer.send_message(settings.KAFKA_TOPIC, {
            "event": "OrderCreated",
            "order_id": created_order.id,
            "total_amount": float(total_amount),
            "user_id": user_id,
            "username": username
        })
        
        return created_order
        
    def list_orders(self, user_id: int):
        return self.repo.get_by_user(user_id)
"""

order_router_code = """from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session
from typing import List
from app.db import get_db
from app.schemas import OrderCreate, OrderOut
from app.service import OrderService
from app.auth import get_current_user, security

router = APIRouter()

def get_service(db: Session = Depends(get_db)) -> OrderService:
    return OrderService(db)

@router.post("/", response_model=OrderOut)
async def create_order(
    order_data: OrderCreate,
    service: OrderService = Depends(get_service),
    current_user: dict = Depends(get_current_user),
    credentials = Depends(security)
):
    return await service.create_order(
        order_data, 
        current_user["user_id"], 
        current_user["username"],
        credentials.credentials
    )

@router.get("/", response_model=List[OrderOut])
def list_orders(
    service: OrderService = Depends(get_service),
    current_user: dict = Depends(get_current_user)
):
    return service.list_orders(current_user["user_id"])
"""

# ---------------------------------------------------------
# PAYMENT SERVICE
# ---------------------------------------------------------
payment_repo_code = """from sqlalchemy.orm import Session
from app.models import Payment
from typing import Optional

class PaymentRepository:
    def __init__(self, db: Session):
        self.db = db

    def create(self, payment: Payment) -> Payment:
        self.db.add(payment)
        self.db.commit()
        self.db.refresh(payment)
        return payment
        
    def get_by_order_id(self, order_id: int) -> Optional[Payment]:
        return self.db.query(Payment).filter(Payment.order_id == order_id).first()
        
    def get_by_user(self, user_id: int):
        return self.db.query(Payment).filter(Payment.user_id == user_id).all()
"""

payment_service_code = """from sqlalchemy.orm import Session
from app.repo import PaymentRepository
from app.models import Payment, PaymentStatus
from app.kafka_producer import kafka_producer
from app.config import settings
from decimal import Decimal
import logging

logger = logging.getLogger(__name__)

class PaymentService:
    def __init__(self, db: Session):
        self.repo = PaymentRepository(db)

    async def process_order_event(self, event: dict):
        if event.get("event") != "OrderCreated":
            return

        logger.info(f"Processing payment for Order {event['order_id']}")

        if self.repo.get_by_order_id(event["order_id"]):
            logger.info("Payment already exists")
            return

        # Create Payment Record
        payment = Payment(
            order_id=event["order_id"],
            user_id=event["user_id"],
            username=event["username"],
            amount=Decimal(str(event["total_amount"])),
            status=PaymentStatus.processing
        )
        self.repo.create(payment)

        # Simulate Payment Gateway
        # In real world, call Stripe/PayPal here
        import asyncio
        await asyncio.sleep(2) 
        
        payment.status = PaymentStatus.completed
        self.repo.create(payment) # Update status

        # Publish Event
        await kafka_producer.send_message(settings.KAFKA_PAYMENT_TOPIC, {
            "event": "PaymentProcessed",
            "payment_id": payment.id,
            "order_id": payment.order_id,
            "status": "completed"
        })
        logger.info(f"Payment completed for Order {event['order_id']}")
        
    def list_payments(self, user_id: int):
        return self.repo.get_by_user(user_id)
"""

payment_router_code = """from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session
from typing import List
from app.db import get_db
from app.schemas import PaymentOut
from app.service import PaymentService
from app.auth import get_current_user

router = APIRouter()

def get_service(db: Session = Depends(get_db)) -> PaymentService:
    return PaymentService(db)

@router.get("/", response_model=List[PaymentOut])
def list_payments(
    service: PaymentService = Depends(get_service),
    current_user: dict = Depends(get_current_user)
):
    return service.list_payments(current_user["user_id"])
"""

# Helper to write files
def write_file(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)
    print(f"Created {path}")

# 1. Update Product Service (In Place)
write_file(f"{base_dir}/app/logging_config.py", logging_config_code)
write_file(f"{base_dir}/app/kafka_producer.py", kafka_producer_code)
write_file(f"{base_dir}/app/repo.py", product_repo_code)
write_file(f"{base_dir}/app/service.py", product_service_code)
write_file(f"{base_dir}/app/router_products.py", product_router_code)

# 2. Create User Service Template
user_dir = f"{templates_dir}/userservice/app"
write_file(f"{user_dir}/logging_config.py", logging_config_code)
write_file(f"{user_dir}/kafka_producer.py", kafka_producer_code)
write_file(f"{user_dir}/repo.py", user_repo_code)
write_file(f"{user_dir}/service.py", user_service_code)
write_file(f"{user_dir}/router_users.py", user_router_code)
# Note: main.py, db.py, models.py, schemas.py, auth.py, config.py need to be copied/created too. 
# I will assume the user can copy the base ones and adapt, or I should generate them. 
# For brevity in this script, I'm focusing on the requested modular files.

# 3. Create Order Service Template
order_dir = f"{templates_dir}/orderservice/app"
write_file(f"{order_dir}/logging_config.py", logging_config_code)
write_file(f"{order_dir}/kafka_producer.py", kafka_producer_code)
write_file(f"{order_dir}/repo.py", order_repo_code)
write_file(f"{order_dir}/service.py", order_service_code)
write_file(f"{order_dir}/router_orders.py", order_router_code)

# 4. Create Payment Service Template
payment_dir = f"{templates_dir}/paymentservice/app"
write_file(f"{payment_dir}/logging_config.py", logging_config_code)
write_file(f"{payment_dir}/kafka_producer.py", kafka_producer_code)
write_file(f"{payment_dir}/repo.py", payment_repo_code)
write_file(f"{payment_dir}/service.py", payment_service_code)
write_file(f"{payment_dir}/router_payments.py", payment_router_code)

print("Modular structure generation complete!")
