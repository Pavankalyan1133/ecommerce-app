from sqlalchemy.orm import Session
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
