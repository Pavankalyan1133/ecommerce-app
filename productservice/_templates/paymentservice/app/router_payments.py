from fastapi import APIRouter, Depends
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
