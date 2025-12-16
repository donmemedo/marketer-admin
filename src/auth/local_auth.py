"""Self-contained authentication system without external dependencies"""
import hashlib
import hmac
import json
import time
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple, Any
from jose import jwt, JWTError
from passlib.context import CryptContext
from fastapi import HTTPException, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from src.config import settings
from src.tools.logger import logger

# Password hashing context
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
bearer_scheme = HTTPBearer(auto_error=False)

class LocalAuthSystem:
    """Self-contained authentication system"""
    
    def __init__(self):
        self.permissions_store = {}
        self.roles_store = {}
        self.users_store = {}
        self.token_blacklist = set()
        
        # Initialize default admin user
        self._create_default_admin()
    
    def _create_default_admin(self):
        """Create default admin user on startup"""
        admin_user = {
            "user_id": str(uuid.uuid4()),
            "username": settings.DEFAULT_ADMIN_USERNAME,
            "email": settings.DEFAULT_ADMIN_EMAIL,
            "hashed_password": self.hash_password(settings.DEFAULT_ADMIN_PASSWORD),
            "full_name": "System Administrator",
            "is_active": True,
            "is_superuser": True,
            "created_at": datetime.utcnow(),
            "roles": ["SuperAdmin"],
            "permissions": ["All.All.All"]  # Grant all permissions
        }
        self.users_store[admin_user["user_id"]] = admin_user
        logger.info("Default admin user created")
    
    def hash_password(self, password: str) -> str:
        """Hash a password using bcrypt"""
        return pwd_context.hash(password)
    
    def verify_password(self, plain_password: str, hashed_password: str) -> bool:
        """Verify a password against its hash"""
        return pwd_context.verify(plain_password, hashed_password)
    
    def create_access_token(self, data: dict, expires_delta: Optional[timedelta] = None) -> str:
        """Create a JWT access token"""
        to_encode = data.copy()
        expire = datetime.utcnow() + (expires_delta or timedelta(minutes=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES))
        to_encode.update({
            "exp": expire,
            "iat": datetime.utcnow(),
            "jti": str(uuid.uuid4()),  # Unique token ID for blacklisting
            "type": "access"
        })
        encoded_jwt = jwt.encode(to_encode, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)
        return encoded_jwt
    
    def create_refresh_token(self, data: dict) -> str:
        """Create a JWT refresh token"""
        to_encode = data.copy()
        expire = datetime.utcnow() + timedelta(days=settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS)
        to_encode.update({
            "exp": expire,
            "iat": datetime.utcnow(),
            "jti": str(uuid.uuid4()),
            "type": "refresh"
        })
        encoded_jwt = jwt.encode(to_encode, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)
        return encoded_jwt
    
    def decode_token(self, token: str) -> dict:
        """Decode and verify a JWT token"""
        try:
            # Check if token is blacklisted
            if token in self.token_blacklist:
                raise HTTPException(status_code=401, detail="Token has been revoked")
            
            payload = jwt.decode(token, settings.JWT_SECRET_KEY, algorithms=[settings.JWT_ALGORITHM])
            return payload
        except JWTError as e:
            raise HTTPException(status_code=401, detail=f"Invalid token: {str(e)}")
    
    def blacklist_token(self, token: str) -> None:
        """Add a token to the blacklist"""
        if settings.TOKEN_BLACKLIST_ENABLED:
            self.token_blacklist.add(token)
    
    def register_user(self, username: str, email: str, password: str, full_name: str = "", 
                     roles: List[str] = None, permissions: List[str] = None) -> dict:
        """Register a new user"""
        # Check if user already exists
        for user in self.users_store.values():
            if user["username"] == username or user["email"] == email:
                raise HTTPException(status_code=400, detail="Username or email already exists")
        
        user_id = str(uuid.uuid4())
        user_data = {
            "user_id": user_id,
            "username": username,
            "email": email,
            "hashed_password": self.hash_password(password),
            "full_name": full_name,
            "is_active": True,
            "is_superuser": False,
            "created_at": datetime.utcnow(),
            "roles": roles or ["User"],
            "permissions": permissions or []
        }
        
        self.users_store[user_id] = user_data
        logger.info(f"User registered: {username}")
        return user_data
    
    def authenticate_user(self, username: str, password: str) -> Optional[dict]:
        """Authenticate a user by username/email and password"""
        user = None
        
        # Find user by username or email
        for u in self.users_store.values():
            if u["username"] == username or u["email"] == username:
                user = u
                break
        
        if not user:
            return None
        
        if not self.verify_password(password, user["hashed_password"]):
            return None
        
        if not user["is_active"]:
            raise HTTPException(status_code=400, detail="User account is inactive")
        
        return user
    
    def get_user_by_id(self, user_id: str) -> Optional[dict]:
        """Get user by ID"""
        return self.users_store.get(user_id)
    
    def get_user_permissions(self, user_id: str) -> List[str]:
        """Get all permissions for a user (direct + role permissions)"""
        user = self.get_user_by_id(user_id)
        if not user:
            return []
        
        # Start with direct permissions
        all_permissions = set(user.get("permissions", []))
        
        # Add permissions from roles
        for role_name in user.get("roles", []):
            role = self.roles_store.get(role_name)
            if role:
                all_permissions.update(role.get("permissions", []))
        
        return list(all_permissions)
    
    def create_role(self, role_name: str, description: str = "", permissions: List[str] = None) -> dict:
        """Create a new role"""
        if role_name in self.roles_store:
            raise HTTPException(status_code=400, detail=f"Role '{role_name}' already exists")
        
        role_data = {
            "name": role_name,
            "description": description,
            "permissions": permissions or [],
            "created_at": datetime.utcnow()
        }
        
        self.roles_store[role_name] = role_data
        logger.info(f"Role created: {role_name}")
        return role_data
    
    def register_permission(self, permission: dict) -> str:
        """Register a permission in the local store"""
        permission_key = f"{permission['service']}.{permission['module']}.{permission['action']}"
        self.permissions_store[permission_key] = permission
        return permission_key
    
    def get_all_permissions(self) -> List[dict]:
        """Get all registered permissions"""
        return list(self.permissions_store.values())


# Global auth system instance
auth_system = LocalAuthSystem()