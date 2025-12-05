from fastapi import APIRouter, Depends, HTTPException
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
