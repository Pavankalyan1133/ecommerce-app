from app.db import Base, engine
from app.models import Product

print("Creating database tables...")
Base.metadata.create_all(bind=engine)
print("Database tables created successfully!")
