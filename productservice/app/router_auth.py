from fastapi import APIRouter
from datetime import datetime, timedelta
import jwt
from app.config import settings

router = APIRouter()

@router.post("/token")
def generate_test_token(username: str = "testuser"):
    """
    Generate a test JWT token for API testing
    
    - **username**: The username to encode in the token (default: testuser)
    """
    payload = {
        "sub": username,
        "exp": datetime.utcnow() + timedelta(hours=24)
    }
    token = jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGO)
    
    return {
        "access_token": token,
        "token_type": "bearer",
        "username": username,
        "expires_in": "24 hours"
    }
