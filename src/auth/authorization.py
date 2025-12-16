"""Updated authorization decorator for standalone system"""
from functools import wraps
from fastapi import HTTPException

from src.tools.logger import logger
from src.auth.standalone_auth import has_permission


def authorize(required_permissions: list):
    """
    Decorator to authorize access based on permissions.

    Args:
        required_permissions: List of permission strings required.
                             User needs at least one of these.
    """

    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            # Get role_perm from kwargs (injected by get_role_permissions dependency)
            role_perm = kwargs.get("role_perm")

            if not role_perm:
                logger.error("No role_perm found in request")
                raise HTTPException(status_code=403, detail="Authorization data missing")

            user_permissions = role_perm.get("permissions", [])

            # Check if user has at least one of the required permissions
            has_access = False
            for required_perm in required_permissions:
                if has_permission(user_permissions, required_perm):
                    has_access = True
                    break

            if not has_access:
                logger.error(f"Unauthorized User. Required: {required_permissions}, Has: {user_permissions}")
                raise HTTPException(
                    status_code=403,
                    detail=f"Unauthorized. Required permissions: {required_permissions}"
                )

            # Log successful authorization
            logger.info(f"User {role_perm.get('sub')} authorized with {required_permissions}")

            return await func(*args, **kwargs)

        return wrapper

    return decorator