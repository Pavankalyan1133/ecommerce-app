# PRODUCT SERVICE - Complete Code
# Port: 8001, Database: productservice_db

## Directory: C:/Projects/productservice/

### File: `.env`
```env
DB_URL=postgresql://postgres:Pava1%40123@localhost:5432/productservice_db
JWT_SECRET=supersecretkey_change_in_production
JWT_ALGO=HS256
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=product_events
USER_SERVICE_URL=http://localhost:8000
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
    KAFKA_TOPIC: str = "product_events"
    USER_SERVICE_URL: str = "http://localhost:8000"

    class Config:
        env_file = ".env"

settings = Settings()
```

### File: `app/models.py`
```python
from sqlalchemy import Column, Integer, String, Text, Numeric, DateTime, Boolean
from datetime import datetime
from app.db import Base

class Product(Base):
    __tablename__ = "products"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(200), nullable=False, index=True)
    description = Column(Text)
    price = Column(Numeric(10, 2), nullable=False)
    stock = Column(Integer, default=0)
    sku = Column(String(100), unique=True, index=True)
    category = Column(String(100))
    is_active = Column(Boolean, default=True)
    created_by = Column(String(100))  # username
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
```

### File: `app/schemas.py`
```python
from pydantic import BaseModel
from typing import Optional
from decimal import Decimal
from datetime import datetime

class ProductCreate(BaseModel):
    name: str
    description: Optional[str] = None
    price: Decimal
    stock: int = 0
    sku: Optional[str] = None
    category: Optional[str] = None

class ProductUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    price: Optional[Decimal] = None
    stock: Optional[int] = None
    category: Optional[str] = None
    is_active: Optional[bool] = None

class ProductOut(BaseModel):
    id: int
    name: str
    description: Optional[str]
    price: Decimal
    stock: int
    sku: Optional[str]
    category: Optional[str]
    is_active: bool
    created_by: Optional[str]
    created_at: datetime

    class Config:
        from_attributes = True
```

### File: `app/auth.py`
```python
import jwt
from fastapi import Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from app.config import settings
from app.exceptions import CredentialsException

security = HTTPBearer()

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    """Validate JWT token and extract user info"""
    token = credentials.credentials
    try:
        payload = jwt.decode(token, settings.JWT_SECRET, algorithms=[settings.JWT_ALGO])
        username: str = payload.get("username")
        user_id: int = payload.get("user_id")
        if username is None or user_id is None:
            raise CredentialsException()
        return {"username": username, "user_id": user_id}
    except jwt.ExpiredSignatureError:
        raise CredentialsException(detail="Token has expired")
    except jwt.PyJWTError:
        raise CredentialsException()
```

### File: `app/router_products.py`
```python
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from typing import List, Optional
from app.db import get_db
from app.models import Product
from app.schemas import ProductCreate, ProductUpdate, ProductOut
from app.auth import get_current_user
from app.kafka_utils import kafka_producer
from app.config import settings

router = APIRouter()

@router.post("/", response_model=ProductOut)
async def create_product(
    product: ProductCreate,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Create a new product"""
    db_product = Product(
        **product.dict(),
        created_by=current_user["username"]
    )
    db.add(db_product)
    db.commit()
    db.refresh(db_product)
    
    # Send Kafka event
    event = {
        "event": "ProductCreated",
        "product_id": db_product.id,
        "name": db_product.name,
        "price": float(db_product.price),
        "stock": db_product.stock,
        "created_by": current_user["username"]
    }
    await kafka_producer.send_message(settings.KAFKA_TOPIC, event)
    
    return db_product

@router.get("/", response_model=List[ProductOut])
def list_products(
    skip: int = 0,
    limit: int = 100,
    category: Optional[str] = None,
    search: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """List all products with optional filters"""
    query = db.query(Product).filter(Product.is_active == True)
    
    if category:
        query = query.filter(Product.category == category)
    if search:
        query = query.filter(Product.name.ilike(f"%{search}%"))
    
    return query.offset(skip).limit(limit).all()

@router.get("/{product_id}", response_model=ProductOut)
def get_product(product_id: int, db: Session = Depends(get_db)):
    """Get product by ID"""
    product = db.query(Product).filter(Product.id == product_id).first()
    if not product:
        raise HTTPException(status_code=404, detail="Product not found")
    return product

@router.put("/{product_id}", response_model=ProductOut)
async def update_product(
    product_id: int,
    product_update: ProductUpdate,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Update a product"""
    db_product = db.query(Product).filter(Product.id == product_id).first()
    if not db_product:
        raise HTTPException(status_code=404, detail="Product not found")
    
    update_data = product_update.dict(exclude_unset=True)
    for field, value in update_data.items():
        setattr(db_product, field, value)
    
    db.commit()
    db.refresh(db_product)
    
    # Send Kafka event
    event = {
        "event": "ProductUpdated",
        "product_id": db_product.id,
        "updated_by": current_user["username"],
        "changes": update_data
    }
    await kafka_producer.send_message(settings.KAFKA_TOPIC, event)
    
    return db_product

@router.delete("/{product_id}")
async def delete_product(
    product_id: int,
    db: Session = Depends(get_db),
    current_user: dict = Depends(get_current_user)
):
    """Soft delete a product"""
    db_product = db.query(Product).filter(Product.id == product_id).first()
    if not db_product:
        raise HTTPException(status_code=404, detail="Product not found")
    
    db_product.is_active = False
    db.commit()
    
    return {"message": "Product deleted successfully"}

@router.post("/{product_id}/reduce-stock")
def reduce_stock(
    product_id: int,
    quantity: int,
    db: Session = Depends(get_db)
):
    """Reduce product stock (called by Order Service)"""
    product = db.query(Product).filter(Product.id == product_id).first()
    if not product:
        raise HTTPException(status_code=404, detail="Product not found")
    
    if product.stock < quantity:
        raise HTTPException(status_code=400, detail="Insufficient stock")
    
    product.stock -= quantity
    db.commit()
    
    return {"message": "Stock updated", "new_stock": product.stock}
```

### File: `app/main.py`
```python
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.router_products import router as products_router
from app.db import Base, engine
from app.kafka_utils import kafka_producer

Base.metadata.create_all(bind=engine)

@asynccontextmanager
async def lifespan(app: FastAPI):
    await kafka_producer.start()
    yield
    await kafka_producer.stop()

app = FastAPI(title="Product Service", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(products_router, prefix="/products", tags=["Products"])

@app.get("/")
def root():
    return {"service": "Product Service", "status": "running", "version": "1.0.0"}

@app.get("/health")
def health_check():
    return {"status": "healthy"}
```

### File: `init_db.py`
```python
from app.db import Base, engine
from app.models import Product

print("Creating database tables for Product Service...")
Base.metadata.create_all(bind=engine)
print("✓ Database tables created successfully!")
```

### File: `run.bat`
```batch
@echo off
echo Starting Product Service on port 8001...
python -m uvicorn app.main:app --reload --port 8001
```

---

Copy `app/db.py`, `app/kafka_utils.py`, and `app/exceptions.py` from User Service (they're identical).
