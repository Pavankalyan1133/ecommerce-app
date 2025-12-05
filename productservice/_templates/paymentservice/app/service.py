from sqlalchemy.orm import Session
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
