# API Endpoints Testing Guide

## Base URL
http://127.0.0.1:8000

---

## 1. Health Check (No Authentication Required)

### GET /
**Description:** Check if the service is running

**cURL:**
```bash
curl http://127.0.0.1:8000/
```

**Expected Response:**
```json
{
  "message": "Product Service Running"
}
```

---

## 2. List All Products (No Authentication Required)

### GET /products/
**Description:** Get all products from the database

**cURL:**
```bash
curl http://127.0.0.1:8000/products/
```

**Expected Response:**
```json
[]
```
*(Empty array if no products exist)*

---

## 3. Create Product (Authentication Required)

### POST /products/
**Description:** Create a new product (requires JWT token)

**Request Body:**
```json
{
  "name": "Laptop",
  "description": "High-performance laptop",
  "price": 999.99,
  "sku": "LAP-001"
}
```

**cURL (with mock token - will fail without real auth):**
```bash
curl -X POST http://127.0.0.1:8000/products/ \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer YOUR_JWT_TOKEN_HERE" \
  -d '{
    "name": "Laptop",
    "description": "High-performance laptop",
    "price": 999.99,
    "sku": "LAP-001"
  }'
```

**Expected Response (Success):**
```json
{
  "id": 1,
  "name": "Laptop",
  "description": "High-performance laptop",
  "price": 999.99,
  "sku": "LAP-001"
}
```

**Expected Response (No Token):**
```json
{
  "detail": "Not authenticated"
}
```

---

## 4. API Documentation (Auto-generated)

### GET /docs
**Description:** Interactive Swagger UI documentation

**URL:** http://127.0.0.1:8000/docs

### GET /redoc
**Description:** ReDoc documentation

**URL:** http://127.0.0.1:8000/redoc

---

## Testing in Browser

1. **Quick Health Check:**
   - Open: http://127.0.0.1:8000/

2. **Interactive Testing:**
   - Open: http://127.0.0.1:8000/docs
   - Try the `/` endpoint
   - Try the `GET /products/` endpoint

3. **Check Database Connection:**
   - The database connection error appears during startup
   - If you see the Uvicorn server running, the basic app works
   - Database operations (like creating/listing products) will fail until DB is properly connected

---

## Current Issues to Fix

⚠️ **Database Connection Error:**
The connection string might still be cached. Try:

1. **Restart the server completely:**
   - Press `CTRL+C` in the terminal
   - Run again: `python -m uvicorn app.main:app --reload`

2. **Verify PostgreSQL is running:**
   ```bash
   # Test PostgreSQL connection manually
   psql -h localhost -U postgres -d productservice
   # Enter password: Pava1@123
   ```

3. **If PostgreSQL service is not running:**
   - Start it from Services (Windows) or use pgAdmin

---

## Notes

- The `/products/` POST endpoint requires authentication (JWT token)
- The `/products/` GET endpoint works without authentication
- Kafka events are sent when products are created
- Make sure PostgreSQL service is running and the database `productservice` exists
