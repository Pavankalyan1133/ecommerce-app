# 🚀 QUICK START GUIDE - E-Commerce Microservices

## ✨ What You Have

A complete e-commerce backend with 4 microservices:

1. **User Service** (Port 8000) - User authentication & management
2. **Product Service** (Port 8001) - Product catalog
3. **Order Service** (Port 8002) - Order management
4. **Payment Service** (Port 8003) - Payment processing

## 📚 Documentation Files

| File | Description |
|------|-------------|
| `ECOMMERCE_ARCHITECTURE.md` | System architecture overview |
| `ECOMMERCE_COMPLETE_GUIDE.md` | Full setup instructions + User Service code |
| `SERVICE_2_PRODUCT.md` | Complete Product Service code |
| `SERVICE_3_ORDER.md` | Complete Order Service code |
| `SERVICE_4_PAYMENT.md` | Complete Payment Service code |

## ⚡ Quick Setup (5 Steps)

### Step 1: Create Service Directories
```powershell
powershell -ExecutionPolicy Bypass -File setup_ecommerce.ps1
```

### Step 2: Copy Code Files
Follow each SERVICE_*.md file to create the Python files in their respective directories.

Or use this PowerShell script to create all files automatically:

```powershell
# Coming soon: auto-generate script
```

### Step 3: Create PostgreSQL Databases
```sql
CREATE DATABASE userservice_db;
CREATE DATABASE productservice_db;
CREATE DATABASE orderservice_db;
CREATE DATABASE paymentservice_db;
```

### Step 4: Install Dependencies
```bash
# For each service (userservice, productservice, orderservice, paymentservice):
cd C:\Projects\[servicename]
pip install -r requirements.txt
python init_db.py
```

### Step 5: Start Everything
```bash
# Terminal 1 - User Service
cd C:\Projects\userservice
run.bat

# Terminal 2 - Product Service  
cd C:\Projects\productservice
run.bat

# Terminal 3 - Order Service
cd C:\Projects\orderservice
run.bat

# Terminal 4 - Payment Service
cd C:\Projects\paymentservice
run.bat
```

## 🧪 Test the Complete Flow

### 1. Register a User
```bash
POST http://localhost:8000/users/register
{
  "email": "customer@example.com",
  "username": "customer1",
  "full_name": "John Customer",
  "password": "password123"
}
```
**Save the `access_token`!**

### 2. Create a Product
```bash
POST http://localhost:8001/products/
Authorization: Bearer <your_token>
{
  "name": "Gaming Laptop",
  "description": "High-performance gaming laptop",
  "price": 1499.99,
  "stock": 50,
  "sku": "GAMING-LAP-001",
  "category": "Electronics"
}
```
**Note the `product_id`!**

### 3. Create an Order
```bash
POST http://localhost:8002/orders/
Authorization: Bearer <your_token>
{
  "items": [
    {
      "product_id": 1,
      "quantity": 2
    }
  ],
  "shipping_address": "123 Main St, City, Country"
}
```

**What happens:**
- ✅ Order Service validates your token with User Service
- ✅ Order Service gets product details from Product Service
- ✅ Order is created
- ✅ Product stock is reduced
- ✅ Kafka event "OrderCreated" is published

### 4. Check Payment (Automatic!)
```bash
GET http://localhost:8003/payments/
Authorization: Bearer <your_token>
```

**What happened:**
- ✅ Payment Service received "OrderCreated" event from Kafka
- ✅ Payment record was created automatically
- ✅ Payment was processed (simulated 2-second delay)
- ✅ Status updated to "completed"
- ✅ "PaymentProcessed" event published to Kafka

## 🌐 API Documentation

Visit these URLs once services are running:
- User Service: http://localhost:8000/docs
- Product Service: http://localhost:8001/docs
- Order Service: http://localhost:8002/docs
- Payment Service: http://localhost:8003/docs

## 🔄 Inter-Service Communication

| From | To | Method | Purpose |
|------|-----|--------|---------|
| All Services | User Service | JWT Token | Authentication |
| Order Service | User Service | HTTP GET | Validate user exists |
| Order Service | Product Service | HTTP GET | Get product details & price |
| Order Service | Product Service | HTTP POST | Reduce stock |
| Payment Service | Order Service | Kafka | Listen for new orders |

## 📊 Kafka Topics

- `user_events` - User registration, updates
- `product_events` - Product creation, updates
- `order_events` - **Order Service → Payment Service**
- `payment_events` - Payment status updates

## ✅ Architecture Features

- ✅ **Microservices** - 4 independent services
- ✅ **JWT Authentication** - Secure token-based auth
- ✅ **HTTP REST APIs** - Synchronous inter-service calls
- ✅ **Kafka Events** - Asynchronous event-driven architecture
- ✅ **PostgreSQL** - Separate database per service
- ✅ **Auto-reload** - Development mode with hot reload
- ✅ **CORS enabled** - Ready for frontend integration
- ✅ **Swagger UI** - Interactive API documentation
- ✅ **Clean Code** - Well-structured, production-ready

## 🎯 Next Steps

1. **Start all services** and test the complete flow
2. **Customize** the business logic for your needs
3. **Add frontend** - React, Vue, or Angular
4. **Add more features**:
   - Email notifications
   - Order tracking
   - Product reviews
   - Shopping cart
   - Wishlist
   - Admin dashboard

## 📞 Service Endpoints Summary

### User Service (8000)
- `POST /users/register` - Register new user
- `POST /users/login` - Login user
- `GET /users/me` - Get current user profile
- `GET /users/{user_id}` - Get user by ID (for other services)

### Product Service (8001)
- `POST /products/` - Create product (auth required)
- `GET /products/` - List products (with filters)
- `GET /products/{product_id}` - Get product details
- `PUT /products/{product_id}` - Update product
- `POST /products/{product_id}/reduce-stock` - Reduce stock

### Order Service (8002)
- `POST /orders/` - Create order (calls User & Product services)
- `GET /orders/` - List user's orders
- `GET /orders/{order_id}` - Get order details
- `PUT /orders/{order_id}/status` - Update order status

### Payment Service (8003)
- `GET /payments/` - List user's payments
- `GET /payments/{payment_id}` - Get payment details
- `GET /payments/order/{order_id}` - Get payment by order

---

## 🎉 You're Ready!

All code is in the SERVICE_*.md files. Follow the documentation and you'll have a complete e-commerce backend running in minutes!

**Happy Coding! 🚀**
