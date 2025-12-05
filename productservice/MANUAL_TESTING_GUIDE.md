# 🧪 Manual Testing Guide - E-Commerce Microservices

Follow these steps to test the entire system using Swagger UI in your browser.

---

## 1️⃣ User Service (Port 8000)
**URL:** [http://localhost:8000/docs](http://localhost:8000/docs)

### A. Register a User
- **Endpoint:** `POST /users/register`
- **Description:** Create a new user account.
- **JSON Body:**
```json
{
  "email": "john.doe@example.com",
  "username": "johndoe",
  "full_name": "John Doe",
  "password": "securepassword123"
}
```
- **Expected Result:** `200 OK` with an `access_token`.

### B. Login
- **Endpoint:** `POST /users/login`
- **Description:** Authenticate and get a token.
- **JSON Body:**
```json
{
  "username": "johndoe",
  "password": "securepassword123"
}
```
- **Expected Result:** `200 OK` with `access_token`.
- **⚠️ IMPORTANT:** Copy the `access_token` (without quotes). You will need it for ALL other services!

---

## 2️⃣ Product Service (Port 8001)
**URL:** [http://localhost:8001/docs](http://localhost:8001/docs)

**⚠️ Authorize First:** Click the "Authorize" button at the top right and paste your `access_token`.

### A. Create a Product
- **Endpoint:** `POST /products/`
- **Description:** Add a new product to the catalog.
- **JSON Body:**
```json
{
  "name": "Gaming Laptop",
  "description": "High-end gaming laptop with RTX 4090",
  "price": 2500.00,
  "stock": 50,
  "sku": "GL-4090-001",
  "category": "Electronics"
}
```
- **Expected Result:** `200 OK` with the created product details.
- **Note:** Remember the `id` of the product (e.g., `1`).

### B. List Products
- **Endpoint:** `GET /products/`
- **Description:** See all available products.
- **Expected Result:** `200 OK` with a list containing your "Gaming Laptop".

---

## 3️⃣ Order Service (Port 8002)
**URL:** [http://localhost:8002/docs](http://localhost:8002/docs)

**⚠️ Authorize First:** Click "Authorize" and paste your `access_token`.

### A. Create an Order
- **Endpoint:** `POST /orders/`
- **Description:** Place an order. This will call User Service (to validate you) and Product Service (to check stock/price).
- **JSON Body:**
```json
{
  "items": [
    {
      "product_id": 1,
      "quantity": 1
    }
  ],
  "shipping_address": "123 Tech Street, Silicon Valley, CA"
}
```
- **Expected Result:** `200 OK` with order details (`status: "pending"`).
- **Note:** Remember the `id` of the order (e.g., `1`).

### B. Check Order Status
- **Endpoint:** `GET /orders/{order_id}`
- **Description:** Get details of your order.
- **JSON Body:** (Path Parameter) `order_id`: `1`
- **Expected Result:** `200 OK` showing the order details.

---

## 4️⃣ Payment Service (Port 8003)
**URL:** [http://localhost:8003/docs](http://localhost:8003/docs)

**⚠️ Authorize First:** Click "Authorize" and paste your `access_token`.

### A. Verify Payment (Automatic)
- **Endpoint:** `GET /payments/order/{order_id}`
- **Description:** Check if payment was processed for your order.
- **JSON Body:** (Path Parameter) `order_id`: `1`
- **Expected Result:** `200 OK`.
  - Look at the `status` field.
  - It should be `"completed"` (or `"processing"` if you are very quick).
  - This confirms the **Kafka** event flow worked: Order Service -> Kafka -> Payment Service.

---

## ✅ Summary of Success

If all steps worked:
1. You registered & logged in (User Service).
2. You created a product (Product Service).
3. You placed an order (Order Service communicating with Product Service).
4. You verified the payment was auto-created (Payment Service consuming Kafka event).

**Your Microservices Architecture is working perfectly!** 🚀
