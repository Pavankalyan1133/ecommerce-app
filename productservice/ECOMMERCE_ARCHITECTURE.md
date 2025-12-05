# E-Commerce Microservices Architecture
# Complete Setup Script for All Services

This script creates a complete e-commerce backend with 4 microservices:
- User Service (Port 8000) - Authentication, User Management
- Product Service (Port 8001) - Product Catalog
- Order Service (Port 8002) - Order Management
- Payment Service (Port 8003) - Payment Processing

## Architecture:

```
┌──────────────┐
│     User     │ ←── Authentication for all services
│   Service    │
│  (Port 8000) │
└──────┬───────┘
       │
       ├─────→ Kafka: UserEvents
       │
┌──────▼───────┐
│   Product    │
│   Service    │ ←── HTTP: Get Product Details
│  (Port 8001) │
└──────┬───────┘
       │
       ├─────→ Kafka: ProductEvents
       │
┌──────▼───────┐
│    Order     │ ←── HTTP: Validate User, Get Products
│   Service    │
│  (Port 8002) │
└──────┬───────┘
       │
       ├─────→ Kafka: OrderEvents
       │
┌──────▼───────┐
│   Payment    │ ←── Kafka Consumer: Process Orders
│   Service    │
│  (Port 8003) │
└──────────────┘
       │
       └─────→ Kafka: PaymentEvents
```

## Communication Matrix:

| Service | Communicates With | Method | Purpose |
|---------|-------------------|--------|---------|
| User Service | All Services | JWT Token | Authentication |
| Product Service | User Service | JWT Validation | Verify authenticated users |
| Order Service | User Service | HTTP + JWT | Validate user exists |
| Order Service | Product Service | HTTP | Get product details & pricing |
| Payment Service | Order Service | Kafka Events | Process order payments |

## Kafka Topics:

- `user_events` - User registration, profile updates
- `product_events` - Product creation, updates
- `order_events` - Order creation, status updates
- `payment_events` - Payment processing, confirmations

## Databases:

- `userservice_db` - Users, profiles
- `productservice_db` - Products, inventory
- `orderservice_db` - Orders, order items
- `paymentservice_db` - Payments, transactions

## Setup Instructions:

### 1. Run setup script (below)
### 2. Create PostgreSQL databases
### 3. Install dependencies for each service
### 4. Start Kafka
### 5. Run all services

---

See ECOMMERCE_COMPLETE_GUIDE.md for full code and setup!
