"""FastAPI dependencies for the standalone authentication system"""
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials

from src.auth.local_auth import auth_system, bearer_scheme
from src.tools.logger import logger


async def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme)
) -> dict:
    """Dependency to get current user from JWT token"""
    if not credentials:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    if credentials.scheme != "Bearer":
        raise HTTPException(status_code=401, detail="Invalid authentication scheme")
    
    token = credentials.credentials
    payload = auth_system.decode_token(token)
    
    user_id = payload.get("sub")
    if not user_id:
        raise HTTPException(status_code=401, detail="Invalid token payload")
    
    user = auth_system.get_user_by_id(user_id)
    if not user:
        raise HTTPException(status_code=401, detail="User not found")
    
    if not user.get("is_active", False):
        raise HTTPException(status_code=400, detail="User account is inactive")
    
    return user


async def get_role_permissions(
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme)
) -> dict:
    """Dependency to get user roles and permissions from token"""
    if not credentials:
        # Return empty permissions for unauthenticated requests
        return {
            "sub": None,
            "client_id": None,
            "roles": [],
            "scopes": [],
            "Marketer": [],
            "permissions": []
        }
    
    token = credentials.credentials
    payload = auth_system.decode_token(token)
    
    user_id = payload.get("sub")
    if not user_id:
        raise HTTPException(status_code=401, detail="Invalid token payload")
    
    user = auth_system.get_user_by_id(user_id)
    if not user:
        raise HTTPException(status_code=401, detail="User not found")
    
    # Get user's permissions
    user_permissions = auth_system.get_user_permissions(user_id)
    
    role_perm = {
        "sub": user_id,
        "client_id": user.get("client_id", "local_system"),
        "roles": user.get("roles", []),
        "scopes": user_permissions,  # Use permissions as scopes
        "Marketer": user.get("Marketer", []),
        "permissions": user_permissions  # Add explicit permissions field
    }
    
    logger.info(f"User {user['username']} has {len(user_permissions)} permissions")
    return role_perm


async def require_permission(permission: str):
    """Factory function to create permission-requiring dependencies"""
    async def permission_dependency(role_perm: dict = Depends(get_role_permissions)):
        user_permissions = role_perm.get("permissions", [])
        
        # Check for exact permission or wildcards
        if not has_permission(user_permissions, permission):
            raise HTTPException(
                status_code=403,
                detail=f"Missing required permission: {permission}"
            )
        return role_perm
    return permission_dependency


def has_permission(user_permissions: List[str], required_permission: str) -> bool:
    """
    Check if user has a specific permission, supporting wildcards.
    
    Permission format: Service.Module.Action
    Wildcards: "All", "*", or specific values
    """
    if "All.All.All" in user_permissions:
        return True
    
    required_parts = required_permission.split(".")
    if len(required_parts) != 3:
        return False
    
    req_service, req_module, req_action = required_parts
    
    for user_perm in user_permissions:
        perm_parts = user_perm.split(".")
        if len(perm_parts) != 3:
            continue
        
        perm_service, perm_module, perm_action = perm_parts
        
        # Check each part with wildcard support
        service_match = (perm_service == req_service or perm_service in ["All", "*"])
        module_match = (perm_module == req_module or perm_module in ["All", "*"])
        action_match = (perm_action == req_action or perm_action in ["All", "*"])
        
        if service_match and module_match and action_match:
            return True
    
    return False