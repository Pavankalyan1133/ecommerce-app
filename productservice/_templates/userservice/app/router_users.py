from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from app.db import get_db
from app.schemas import UserCreate, UserLogin, Token, UserOut
from app.service import UserService
from app.auth import get_current_user

router = APIRouter()

def get_service(db: Session = Depends(get_db)) -> UserService:
    return UserService(db)

@router.post("/register", response_model=Token)
async def register(user_data: UserCreate, service: UserService = Depends(get_service)):
    return await service.register_user(user_data)

@router.post("/login", response_model=Token)
def login(user_data: UserLogin, service: UserService = Depends(get_service)):
    return service.login_user(user_data)

@router.get("/{user_id}", response_model=UserOut)
def get_user(user_id: int, service: UserService = Depends(get_service)):
    user = service.get_user(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user
