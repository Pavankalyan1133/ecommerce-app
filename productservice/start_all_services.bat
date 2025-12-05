@echo off
echo ===================================================
echo   DEPLOYING AND STARTING E-COMMERCE MICROSERVICES
echo ===================================================

REM 1. Create Directories
mkdir C:\Projects\userservice\app 2>nul
mkdir C:\Projects\orderservice\app 2>nul
mkdir C:\Projects\paymentservice\app 2>nul

REM 2. Copy Code
echo Copying User Service...
xcopy /Y /E C:\Projects\productservice\_templates\userservice\* C:\Projects\userservice\
echo Copying Order Service...
xcopy /Y /E C:\Projects\productservice\_templates\orderservice\* C:\Projects\orderservice\
echo Copying Payment Service...
xcopy /Y /E C:\Projects\productservice\_templates\paymentservice\* C:\Projects\paymentservice\

REM 3. Start Services
echo.
echo Starting Services...

start "User Service (8000)" cmd /k "cd /d C:\Projects\userservice && python -m uvicorn app.main:app --reload --port 8000"
start "Product Service (8001)" cmd /k "cd /d C:\Projects\productservice && python -m uvicorn app.main:app --reload --port 8001"
start "Order Service (8002)" cmd /k "cd /d C:\Projects\orderservice && python -m uvicorn app.main:app --reload --port 8002"
start "Payment Service (8003)" cmd /k "cd /d C:\Projects\paymentservice && python -m uvicorn app.main:app --reload --port 8003"

echo.
echo ✅ All services started in separate windows!
echo.
echo NOW RUN THE TEST:
echo python test_system.py
echo.
pause
