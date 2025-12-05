from fastapi import APIRouter, Depends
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
