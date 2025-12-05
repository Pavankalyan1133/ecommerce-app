from sqlalchemy.orm import Session
from app.repo import UserRepository
from app.schemas import UserCreate, UserLogin, Token
from app.models import User
from app.auth import hash_password, verify_password, create_access_token
from app.exceptions import UserExistsException, CredentialsException
from app.kafka_producer import kafka_producer
from app.config import settings

class UserService:
    def __init__(self, db: Session):
        self.repo = UserRepository(db)

    async def register_user(self, user_data: UserCreate) -> Token:
        if self.repo.get_by_email(user_data.email):
            raise UserExistsException("Email already registered")
        if self.repo.get_by_username(user_data.username):
            raise UserExistsException("Username already taken")

        new_user = User(
            email=user_data.email,
            username=user_data.username,
            full_name=user_data.full_name,
            hashed_password=hash_password(user_data.password)
        )
        created_user = self.repo.create(new_user)

        await kafka_producer.send_message(settings.KAFKA_TOPIC, {
            "event": "UserCreated",
            "user_id": created_user.id,
            "email": created_user.email
        })

        token = create_access_token({"user_id": created_user.id, "username": created_user.username})
        return Token(access_token=token, token_type="bearer", user=created_user)

    def login_user(self, login_data: UserLogin) -> Token:
        user = self.repo.get_by_username(login_data.username)
        if not user or not verify_password(login_data.password, user.hashed_password):
            raise CredentialsException("Invalid credentials")
        
        token = create_access_token({"user_id": user.id, "username": user.username})
        return Token(access_token=token, token_type="bearer", user=user)
        
    def get_user(self, user_id: int) -> User:
        return self.repo.get_by_id(user_id)
