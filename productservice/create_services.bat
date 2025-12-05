@echo off
echo ==================================
echo  Creating OrderREM Create orderservice directory structure
mkdir C:\Projects\orderservice 2>nul
mkdir C:\Projects\orderservice\app 2>nul

echo Creating Order Service files...

REM .env
(
echo DB_URL=postgresql://postgres:Pava1%%40123@localhost:5432/orderservice
echo JWT_SECRET=supersecretkey
echo JWT_ALGO=HS256
echo KAFKA_BOOTSTRAP_SERVERS=localhost:9092
echo KAFKA_TOPIC=order_events
echo PRODUCT_SERVICE_URL=http://localhost:8000
) > C:\Projects\orderservice\.env

REM requirements.txt
(
echo fastapi
echo uvicorn
echo sqlalchemy
echo psycopg2-binary
echo python-dotenv
echo pydantic-settings
echo pyjwt
echo aiokafka
echo httpx
) > C:\Projects\orderservice\requirements.txt

REM run.bat
(
echo @echo off
echo python -m uvicorn app.main:app --reload --port 8001
) > C:\Projects\orderservice\run.bat

echo.
echo ==================================
echo  Creating Payment Service
echo ==================================

REM Create paymentservice directory structure
mkdir C:\Projects\paymentservice 2>nul
mkdir C:\Projects\paymentservice\app 2>nul

echo Creating Payment Service files...

REM .env
(
echo DB_URL=postgresql://postgres:Pava1%%40123@localhost:5432/paymentservice
echo JWT_SECRET=supersecretkey
echo JWT_ALGO=HS256
echo KAFKA_BOOTSTRAP_SERVERS=localhost:9092
echo KAFKA_ORDER_TOPIC=order_events
echo KAFKA_PAYMENT_TOPIC=payment_events
) > C:\Projects\paymentservice\.env

REM requirements.txt
(
echo fastapi
echo uvicorn
echo sqlalchemy
echo psycopg2-binary
echo python-dotenv
echo pydantic-settings
echo pyjwt
echo aiokafka
) > C:\Projects\paymentservice\requirements.txt

REM run.bat
(
echo @echo off
echo python -m uvicorn app.main:app --reload --port 8002
) > C:\Projects\paymentservice\run.bat

echo.
echo ==================================
echo  SERVICES CREATED!
echo ==================================
echo.
echo Next:
echo 1. Open MICROSERVICES_GUIDE.md for complete instructions
echo 2. Install Python code files (follow the guide)
echo 3. Create PostgreSQL databases
echo 4. Run the services!
echo.
pause
