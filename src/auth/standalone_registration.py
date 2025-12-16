"""Standalone permission registration without external APIs"""
from datetime import datetime
from typing import List, Dict
import uuid

from src.auth.local_auth import auth_system
from src.auth.permission_enum import Actions, Modules, Service
from src.tools.logger import logger


def generate_all_permissions() -> List[Dict]:
    """Generate all possible permissions from enums"""
    permissions = []
    
    for service in Service:
        for module in Modules:
            for action in Actions:
                permission = {
                    "permission_id": str(uuid.uuid4()),
                    "service": service.name,
                    "serviceTitle": service.value,
                    "module": module.name,
                    "moduleTitle": module.value,
                    "action": action.name,
                    "actionTitle": action.value,
                    "created_at": datetime.utcnow(),
                    "is_active": True
                }
                permissions.append(permission)
    
    logger.info(f"Generated {len(permissions)} permissions")
    return permissions


def register_all_permissions_locally() -> Dict:
    """Register all permissions in the local auth system"""
    permissions = generate_all_permissions()
    
    registered_count = 0
    for permission in permissions:
        try:
            auth_system.register_permission(permission)
            registered_count += 1
        except Exception as e:
            logger.error(f"Failed to register permission {permission}: {e}")
    
    # Also create default roles
    create_default_roles()
    
    result = {
        "status": "success",
        "message": f"Registered {registered_count} permissions locally",
        "total_permissions": len(permissions),
        "registered_at": datetime.utcnow().isoformat()
    }
    
    logger.info(f"Permission registration complete: {result}")
    return result


def create_default_roles() -> None:
    """Create default roles with permissions"""
    
    # SuperAdmin role (all permissions)
    superadmin_perms = ["All.All.All"]
    auth_system.create_role(
        role_name="SuperAdmin",
        description="Full system access",
        permissions=superadmin_perms
    )
    
    # Admin role (most permissions)
    admin_perms = [
        "MarketerAdmin.Marketer.All",
        "MarketerAdmin.Factor.All",
        "MarketerAdmin.Accounting.All",
        "MarketerAdmin.User.All",
        "MarketerAdmin.Database.Read"
    ]
    auth_system.create_role(
        role_name="Admin",
        description="Administrator with most permissions",
        permissions=admin_perms
    )
    
    # MarketerManager role
    marketer_manager_perms = [
        "MarketerAdmin.Marketer.Read",
        "MarketerAdmin.Marketer.Create",
        "MarketerAdmin.Marketer.Update",
        "MarketerAdmin.Factor.Read",
        "MarketerAdmin.Factor.Create"
    ]
    auth_system.create_role(
        role_name="MarketerManager",
        description="Marketer management role",
        permissions=marketer_manager_perms
    )
    
    # Viewer role (read-only)
    viewer_perms = [
        "MarketerAdmin.Marketer.Read",
        "MarketerAdmin.Factor.Read",
        "MarketerAdmin.Accounting.Read",
        "MarketerAdmin.User.Read"
    ]
    auth_system.create_role(
        role_name="Viewer",
        description="Read-only access",
        permissions=viewer_perms
    )
    
    # User role (basic access)
    user_perms = [
        "MarketerAdmin.Marketer.Read",
        "MarketerAdmin.Factor.Read"
    ]
    auth_system.create_role(
        role_name="User",
        description="Basic user access",
        permissions=user_perms
    )
    
    logger.info("Default roles created successfully")