import asyncio
import httpx
import sys
import time
from pprint import pprint

# Configuration
BASE_URLS = {
    "user": "http://localhost:8000",
    "product": "http://localhost:8001",
    "order": "http://localhost:8002",
    "payment": "http://localhost:8003"
}

# Test Data
TEST_USER = {
    "email": f"test_user_{int(time.time())}@example.com",
    "username": f"user_{int(time.time())}",
    "full_name": "Test User",
    "password": "password123"
}

TEST_PRODUCT = {
    "name": "Test Laptop",
    "description": "High performance laptop",
    "price": 1500.00,
    "stock": 100,
    "sku": f"LAP-{int(time.time())}",
    "category": "Electronics"
}

async def check_health():
    print("\n🏥 CHECKING SERVICE HEALTH...")
    async with httpx.AsyncClient() as client:
        for name, url in BASE_URLS.items():
            try:
                resp = await client.get(f"{url}/health", timeout=2.0)
                if resp.status_code == 200:
                    print(f"✅ {name.capitalize()} Service is UP ({url})")
                else:
                    print(f"⚠️ {name.capitalize()} Service returned {resp.status_code}")
            except Exception:
                print(f"❌ {name.capitalize()} Service is DOWN ({url})")
                return False
    return True

async def run_test_flow():
    async with httpx.AsyncClient() as client:
        print("\n🚀 STARTING E-COMMERCE FLOW TEST")
        print("==================================")

        # 1. Register User
        print(f"\n1️⃣  Registering User: {TEST_USER['username']}...")
        resp = await client.post(f"{BASE_URLS['user']}/users/register", json=TEST_USER)
        if resp.status_code != 200:
            print(f"❌ Registration Failed: {resp.text}")
            return
        print("✅ User Registered")

        # 2. Login
        print("\n2️⃣  Logging in...")
        resp = await client.post(f"{BASE_URLS['user']}/users/login", json={
            "username": TEST_USER["username"],
            "password": TEST_USER["password"]
        })
        if resp.status_code != 200:
            print(f"❌ Login Failed: {resp.text}")
            return
        token = resp.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}
        print(f"✅ Login Successful. Token: {token[:20]}...")

        # 3. Create Product
        print("\n3️⃣  Creating Product...")
        resp = await client.post(
            f"{BASE_URLS['product']}/products/", 
            json=TEST_PRODUCT, 
            headers=headers
        )
        if resp.status_code != 200:
            print(f"❌ Product Creation Failed: {resp.text}")
            return
        product = resp.json()
        product_id = product["id"]
        print(f"✅ Product Created: ID {product_id} - {product['name']} (${product['price']})")

        # 4. Create Order
        print("\n4️⃣  Creating Order...")
        order_payload = {
            "items": [
                {"product_id": product_id, "quantity": 2}
            ],
            "shipping_address": "123 Test St"
        }
        resp = await client.post(
            f"{BASE_URLS['order']}/orders/", 
            json=order_payload, 
            headers=headers
        )
        if resp.status_code != 200:
            print(f"❌ Order Creation Failed: {resp.text}")
            return
        order = resp.json()
        order_id = order["id"]
        print(f"✅ Order Created: ID {order_id} - Total: ${order['total_amount']}")

        # 5. Verify Stock Reduction
        print("\n5️⃣  Verifying Stock Reduction...")
        resp = await client.get(f"{BASE_URLS['product']}/products/{product_id}", headers=headers)
        current_stock = resp.json()["stock"]
        expected_stock = TEST_PRODUCT["stock"] - 2
        if current_stock == expected_stock:
            print(f"✅ Stock Updated Correctly: {current_stock} (Was {TEST_PRODUCT['stock']})")
        else:
            print(f"⚠️ Stock Mismatch: Expected {expected_stock}, Got {current_stock}")

        # 6. Check Payment (Async Kafka)
        print("\n6️⃣  Checking Payment Status (Waiting for Kafka)...")
        for i in range(10):
            resp = await client.get(
                f"{BASE_URLS['payment']}/payments/order/{order_id}", 
                headers=headers
            )
            if resp.status_code == 200:
                payment = resp.json()
                print(f"✅ Payment Found: ID {payment['id']} - Status: {payment['status']}")
                if payment['status'] == 'completed':
                    print("🎉 FULL FLOW SUCCESSFUL!")
                    return
            else:
                print(f"   Waiting for payment processing... ({i+1}/10)")
            
            await asyncio.sleep(1)
        
        print("⚠️ Payment verification timed out (Kafka might be slow or down)")

if __name__ == "__main__":
    if sys.platform == 'win32':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    if loop.run_until_complete(check_health()):
        loop.run_until_complete(run_test_flow())
    else:
        print("\n❌ Cannot run tests because one or more services are down.")
        print("   Please run 'start_all_services.bat' first.")
