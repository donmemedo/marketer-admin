"""Self-contained authentication configuration"""
from pydantic_settings import BaseSettings
from typing import Optional
import secrets


class Settings(BaseSettings):
    # MongoDB Configuration
    MONGO_CONNECTION_STRING: str = "mongodb://root:root@172.24.65.105:30001/?timeoutMS=2000"
    MONGO_DATABASE: str = "brokerage"
    CUSTOMER_COLLECTION: str = "customers"
    MARKETER_COLLECTION: str = "MarketerTable"
    FACTOR_COLLECTION: str = "MarketerFactor"
    FIRMS_COLLECTION: str = "firms"

    # JWT Configuration (for local authentication)
    JWT_SECRET_KEY: str = secrets.token_urlsafe(32)  # Auto-generated secret
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    JWT_REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # Application Settings
    APP_NAME: str = "Marketer Admin"
    APP_VERSION: str = "2.0.0"
    API_PREFIX: str = "/api"
    DEBUG: bool = True

    # CORS Settings
    CORS_ORIGINS: list = ["http://localhost:3000", "http://localhost:8000"]

    # Permission System Settings
    AUTO_REGISTER_PERMISSIONS: bool = True
    DEFAULT_ADMIN_USERNAME: str = "admin"
    DEFAULT_ADMIN_PASSWORD: str = "Admin123!"  # Change in production!
    DEFAULT_ADMIN_EMAIL: str = "admin@marketer.local"

    # Security Settings
    PASSWORD_HASH_ALGORITHM: str = "bcrypt"
    TOKEN_BLACKLIST_ENABLED: bool = True

    # Server Settings
    HOST: str = "0.0.0.0"
    PORT: int = 8000

    # Database Collections for Auth
    USERS_COLLECTION: str = "auth_users"
    ROLES_COLLECTION: str = "auth_roles"
    PERMISSIONS_COLLECTION: str = "auth_permissions"
    TOKENS_COLLECTION: str = "auth_tokens"

    class Config:
        env_file = ".env"
        case_sensitive = True


settings = Settings()