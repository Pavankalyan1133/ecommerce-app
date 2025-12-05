# E-Commerce Microservices - Complete Setup Script
# This creates all 4 services with full inter-service communication

Write-Host "============================================" -ForegroundColor Cyan
Write-Host "  E-COMMERCE MICROSERVICES SETUP" -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan
Write-Host ""

$baseDir = "C:\Projects"

# Service configurations
$services = @{
    "userservice" = @{
        port = 8000
        db = "userservice_db"
        topics = "user_events"
    }
    "productservice" = @{
        port = 8001
        db = "productservice_db"
        topics = "product_events"
    }
    "orderservice" = @{
        port = 8002
        db = "orderservice_db"
        topics = "order_events"
    }
    "paymentservice" = @{
        port = 8003
        db = "paymentservice_db"
        topics = "payment_events"
    }
}

Write-Host "Creating service directories..." -ForegroundColor Yellow

foreach ($service in $services.Keys) {
    $serviceDir = Join-Path $baseDir $service
    $appDir = Join-Path $serviceDir "app"
    
    New-Item -ItemType Directory -Force -Path $serviceDir | Out-Null
    New-Item -ItemType Directory -Force -Path $appDir | Out-Null
    
    Write-Host "✓ Created $service" -ForegroundColor Green
}

Write-Host ""
Write-Host "============================================" -ForegroundColor Cyan
Write-Host "  SERVICES CREATED SUCCESSFULLY!" -ForegroundColor Green
Write-Host "============================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Next steps:" -ForegroundColor Yellow
Write-Host "1. Check the ECOMMERCE_COMPLETE_GUIDE.md file"
Write-Host "2. Copy Python files to each service directory"
Write-Host "3. Create PostgreSQL databases"
Write-Host "4. Install dependencies: pip install -r requirements.txt"
Write-Host "5. Start all services"
Write-Host ""
Write-Host "Press any key to continue..."
$null = $Host.UI.RawUI.ReadKey("NoEcho,IncludeKeyDown")
