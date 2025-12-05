from sqlalchemy.orm import Session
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
