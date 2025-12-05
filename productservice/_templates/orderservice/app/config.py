from pydantic_settings import BaseSettings
class Settings(BaseSettings):
    DB_URL: str = "postgresql://postgres:Pava1%40123@localhost:5432/orderservice_db"
    JWT_SECRET: str = "supersecretkey"
    JWT_ALGO: str = "HS256"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "order_events"
    PRODUCT_SERVICE_URL: str = "http://localhost:8001"
    class Config:
        env_file = ".env"
settings = Settings()
