from sqlalchemy.orm import Session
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
