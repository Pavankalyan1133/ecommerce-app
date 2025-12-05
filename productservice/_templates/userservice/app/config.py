from pydantic_settings import BaseSettings
class Settings(BaseSettings):
    DB_URL: str = "postgresql://postgres:Pava1%40123@localhost:5432/userservice_db"
    JWT_SECRET: str = "supersecretkey"
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "user_events"
    class Config:
        env_file = ".env"
settings = Settings()
