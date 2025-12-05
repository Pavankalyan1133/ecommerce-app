# Microservices Architecture - Complete Guide

## 🏗️ Architecture Overview

This is a complete microservices architecture with **3 services** that communicate with each other:

```
┌─────────────────┐      HTTP       ┌─────────────────┐      Kafka      ┌─────────────────┐
│                 │ ──────────────> │                 │ ─────────────> │                 │
│  Product        │                 │  Order          │                 │  Payment        │
│  Service        │                 │  Service        │                 │  Service        │
│  (Port 8000)    │                 │  (Port 8001)    │                 │  (Port 8002)    │
└─────────────────┘                 └─────────────────┘                 └─────────────────┘
      ↓                                    ↓                                    ↓
  PostgreSQL                           PostgreSQL                           PostgreSQL
  (productservice)                     (orderservice)                       (paymentservice)
```

### Communication Flow:
1. **Product Service** → Creates and manages products
2. **Order Service** → Calls Product Service (HTTP) to validate products, creates orders, publishes to Kafka
3. **Payment Service** → Listens to Kafka for new orders, processes payments automatically

---

## 🚀 Quick Setup

### Step 1: Run the Setup Script

```bash
cd C:/Projects/productservice
python setup_microservices.py
```

This will create:
- `C:/Projects/orderservice` - Complete Order Service
- `C:/Projects/paymentservice` - Complete Payment Service
- Updated Product Service with new endpoint

### Step 2: Create PostgreSQL Databases

```sql
-- Create databases
CREATE DATABASE productservice;
CREATE DATABASE orderservice;
CREATE DATABASE paymentservice;
```

Or run the SQL files:
```bash
psql -U postgres -f C:/Projects/productservice/setup_postgres.sql
psql -U postgres -f C:/Projects/orderservice/setup_postgres.sql
psql -U postgres -f C:/Projects/paymentservice/setup_postgres.sql
```

### Step 3: Install Dependencies

```bash
# Product Service
cd C:/Projects/productservice
pip install -r requirements.txt

# Order Service
cd C:/Projects/orderservice
pip install -r requirements.txt

# Payment Service
cd C:/Projects/paymentservice
pip install -r requirements.txt
```

### Step 4: Start Kafka

Make sure Kafka is running on `localhost:9092`

```bash
# Start Zookeeper
zookeeper-server-start.bat config/zookeeper.properties

# Start Kafka
kafka-server-start.bat config/server.properties
```

### Step 5: Start All Services

**Terminal 1 - Product Service:**
```bash
cd C:/Projects/productservice
python -m uvicorn app.main:app --reload --port 8000
```

**Terminal 2 - Order Service:**
```bash
cd C:/Projects/orderservice
python -m uvicorn app.main:app --reload --port 8001
```

**Terminal 3 - Payment Service:**
```bash
cd C:/Projects/paymentservice
python -m uvicorn app.main:app --reload --port 8002
```

---

## 📋 Testing the Complete Flow

### 1. Product Service (http://localhost:8000/docs)

**a) Generate Token:**
```bash
POST /auth/token
# Copy the access_token
```

**b) Create a Product:**
```bash
POST /products/
Authorization: Bearer <your_token>

{
  "name": "Laptop",
  "description": "High-performance laptop",
  "price": 999.99,
  "sku": "LAP-001"
}

# Response: { "id": 1, "name": "Laptop", ... }
```

### 2. Order Service (http://localhost:8001/docs)

**a) Generate Token:**
```bash
POST /auth/token
# Copy the access_token
```

**b) Create an Order:**
```bash
POST /orders/
Authorization: Bearer <your_token>

{
  "items": [
    {
      "product_id": 1,
      "quantity": 2
    }
  ]
}

# This will:
# 1. Call Product Service to validate product exists
# 2. Calculate total amount
# 3. Create the order
# 4. Publish "OrderCreated" event to Kafka
```

### 3. Payment Service (http://localhost:8002/docs)

**Payment is created automatically!** The Payment Service listens to Kafka and:
1. Receives the "OrderCreated" event
2. Creates a payment record
3. Processes the payment
4. Publishes "PaymentProcessed" event

**Check the payment:**
```bash
GET /payments/
Authorization: Bearer <your_token>

# You'll see the payment for your order
```

---

## 🎯 API Endpoints

### Product Service (Port 8000)
- `GET /` - Health check
- `POST /auth/token` - Generate token
- `POST /products/` - Create product (requires auth)
- `GET /products/` - List all products
- `GET /products/{id}` - Get single product

### Order Service (Port 8001)
- `GET /` - Health check
- `POST /auth/token` - Generate token
- `POST /orders/` - Create order (requires auth, calls Product Service)
- `GET /orders/` - List user's orders (requires auth)
- `GET /orders/{id}` - Get single order (requires auth)

### Payment Service (Port 8002)
- `GET /` - Health check
- `POST /auth/token` - Generate token
- `GET /payments/` - List user's payments (requires auth)
- `GET /payments/{id}` - Get single payment (requires auth)
- `GET /payments/order/{order_id}` - Get payment by order ID (requires auth)

---

## 📊 Database Schema

### Product Service
```sql
products (
    id, name, description, price, sku
)
```

### Order Service
```sql
orders (
    id, user_id, total_amount, status, created_at
)
order_items (
    id, order_id, product_id, product_name, quantity, price
)
```

### Payment Service
```sql
payments (
    id, order_id, user_id, amount, status, 
    payment_method, transaction_id, created_at, processed_at
)
```

---

## 🔔 Kafka Topics

- `product_events` - Product creation events
- `order_events` - Order creation events
- `payment_events` - Payment processing events

---

## 🔒 Security Features

All services include:
- ✅ JWT Authentication
- ✅ HTTPBearer token authorization
- ✅ Custom security exceptions:
  - `CredentialsException`
  - `TokenExpiredException`
  - `PermissionDeniedException`

---

## 🧪 Complete Test Scenario

1. **Create a Product** in Product Service
2. **Create an Order** in Order Service (it validates the product via HTTP)
3. **Kafka event** is published: `OrderCreated`
4. **Payment Service** receives the event automatically
5. **Payment is processed** and stored
6. **Kafka event** is published: `PaymentProcessed`
7. **Check payment status** in Payment Service

---

## 📁 Project Structure

```
C:/Projects/
├── productservice/
│   ├── app/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── config.py
│   │   ├── db.py
│   │   ├── models.py
│   │   ├── schemas.py
│   │   ├── auth.py
│   │   ├── exceptions.py
│   │   ├── kafka_utils.py
│   │   ├── router_products.py
│   │   └── router_auth.py
│   ├── .env
│   ├── requirements.txt
│   └── setup_postgres.sql
├── orderservice/
│   ├── app/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── config.py
│   │   ├── db.py
│   │   ├── models.py
│   │   ├── schemas.py
│   │   ├── auth.py
│   │   ├── exceptions.py
│   │   ├── kafka_utils.py
│   │   ├── product_client.py  ← HTTP client for Product Service
│   │   ├── router_orders.py
│   │   └── router_auth.py
│   ├── .env
│   ├── requirements.txt
│   └── setup_postgres.sql
└── paymentservice/
    ├── app/
    │   ├── __init__.py
    │   ├── main.py
    │   ├── config.py
    │   ├── db.py
    │   ├── models.py
    │   ├── schemas.py
    │   ├── auth.py
    │   ├── exceptions.py
    │   ├── kafka_utils.py
    │   ├── payment_processor.py  ← Kafka event processor
    │   ├── router_payments.py
    │   └── router_auth.py
    ├── .env
    ├── requirements.txt
    └── setup_postgres.sql
```

---

## 🛠️ Troubleshooting

### Kafka Connection Issues
- Make sure Kafka is running on `localhost:9092`
- Check `KAFKA_BOOTSTRAP_SERVERS` in `.env` files

### Database Connection Issues
- Verify PostgreSQL is running
- Check database names are created
- Verify password in `.env` files (use `%40` for `@` symbol)

### Service Communication Issues
- Ensure all services are running
- Check `PRODUCT_SERVICE_URL` in Order Service `.env`
- Verify ports: 8000, 8001, 8002

---

## 🎉 Features

✅ **Microservices Architecture** - 3 independent services
✅ **Event-Driven** - Kafka for async communication
✅ **RESTful APIs** - HTTP for synchronous calls
✅ **JWT Authentication** - Secure endpoints
✅ **PostgreSQL** - Relational database for each service
✅ **Auto-reload** - Development mode with hot reload
✅ **Swagger UI** - Interactive API documentation
✅ **Custom Exceptions** - Clean error handling
✅ **Clean Architecture** - Separation of concerns

---

## 📝 Notes

- All services share the same JWT secret for simplicity (in production, use service-to-service authentication)
- Payment processing is simulated (in production, integrate with real payment gateways)
- Kafka consumer runs in the background in Payment Service
- Services can be scaled independently
