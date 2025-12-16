"""Unified FastAPI application with both local and external authentication systems"""
from contextlib import asynccontextmanager
import datetime
from fastapi import FastAPI, Depends, HTTPException, status, Body, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordRequestForm
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from khayyam import JalaliDatetime as jd
import asyncio
from pydantic import BaseModel, EmailStr
from typing import Optional, List

from src.config import settings
from src.auth.local_auth import auth_system
from src.auth.standalone_auth import get_current_user, get_role_permissions, require_permission
from src.auth.standalone_registration import register_all_permissions_locally, create_default_roles
from src.auth.authorization import authorize
from src.tools.database import get_database
from src.tools.errors import get_error
from src.tools.logger import logger

# Import routers from old system
from routers.client_marketer import client_marketer
from routers.client_user import client_user
from routers.client_volume_and_fee import client_volume_and_fee
from routers.database import database
from routers.factor import factor
from routers.factor_marketer_contract import marketer_contract
from routers.factor_marketer_contract_coefficient import marketer_contract_coefficient
from routers.factor_marketer_contract_deduction import marketer_contract_deduction
from routers.factor_marketer_ref_code import marketer_ref_code
from routers.factors import factors
from routers.grpc_services import grpc_services
from routers.marketer import marketer, marketer_relation
from routers.user import user
from routers.tbs_data_crawler import tbs_data_crawler
from auth.permissions import permissions
from auth.registration import get_token, set_permissions

# ============ PYDANTIC MODELS FOR LOCAL AUTH ============

class UserCreate(BaseModel):
    username: str
    email: EmailStr
    password: str
    full_name: Optional[str] = ""
    roles: Optional[List[str]] = ["User"]

class UserResponse(BaseModel):
    user_id: str
    username: str
    email: str
    full_name: str
    is_active: bool
    roles: List[str]
    created_at: str

class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "bearer"
    expires_in: int

class PermissionRequest(BaseModel):
    username: str
    permission: str

# ============ LIFESPAN MANAGER ============

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown events for unified application"""
    print("🚀 Starting unified application...")

    # Old system initialization
    get_database()
    try:
        token = await get_token()
        await set_permissions(permissions, token)
        logger.info("✅ Old authentication system initialized")
    except Exception as e:
        logger.warning(f"⚠️ Old auth system not available: {str(e)}")

    # New system initialization
    if settings.AUTO_REGISTER_PERMISSIONS:
        print("📋 Registering permissions for local auth...")
        try:
            result = register_all_permissions_locally()
            print(f"✅ {result['message']}")
            logger.info("Local authentication system initialized")
        except Exception as e:
            logger.error(f"Failed to initialize local auth: {str(e)}")

    # Start periodic tasks
    loop = asyncio.get_event_loop()
    loop.create_task(periodic())

    print("👤 Default local admin credentials:")
    print(f"   Username: {settings.DEFAULT_ADMIN_USERNAME}")
    print(f"   Password: {settings.DEFAULT_ADMIN_PASSWORD}")
    print(f"   Email: {settings.DEFAULT_ADMIN_EMAIL}")

    yield

    print("👋 Shutting down...")

# ============ PERIODIC TASK ============

async def periodic():
    """Periodic database health check"""
    while True:
        db = get_database()
        try:
            db.dbhealthcheck.insert_one({"Time": datetime.datetime.now().isoformat()})
            logger.info(
                f"Database Connection is OK in {datetime.datetime.now().isoformat()}"
            )
        except Exception as e:
            logger.critical(
                f"Database Connection is FAILED in {datetime.datetime.now().isoformat()}: {str(e)}"
            )

        await asyncio.sleep(300)

# ============ CREATE FASTAPI APP ============

app = FastAPI(
    version=settings.APP_VERSION,
    title=f"{settings.APP_NAME} (Unified)",
    docs_url="/docs",
    redoc_url="/redocs",
    lifespan=lifespan
)

# ============ CORS MIDDLEWARE ============

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS if hasattr(settings, 'CORS_ORIGINS') else settings.ORIGINS.split(","),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ============ EXCEPTION HANDLERS ============

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc):
    status = 400
    try:
        err = get_error(exc.errors().__name__, exc.body["code"])
        status = exc.body["status"]
    except:
        for e in exc.errors():
            try:
                err = get_error(e["type"], e["ctx"]["error"])
                status = err["code"]
            except:
                err = get_error(e["type"], e["msg"])
                status = err["code"]
    response = {
        "result": [],
        "timeGenerated": jd.now().strftime("%Y-%m-%dT%H:%M:%S.%f"),
        "error": err,
    }
    logger.error(exc)
    return JSONResponse(status_code=status, content=response)

@app.exception_handler(HTTPException)
async def http_exception_handler(request, exc):
    """Custom HTTP exception handler"""
    return {
        "status": "error",
        "message": exc.detail,
        "status_code": exc.status_code,
        "path": request.url.path
    }

# ============ PUBLIC ENDPOINTS ============

@app.get("/", tags=["Public"])
async def root():
    """Root endpoint with system info"""
    return {
        "service": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "status": "running",
        "authentication": "unified (local + external)",
        "docs": "/docs"
    }

@app.get("/health-check", tags=["Public"])
async def health_check():
    """Health check endpoint"""
    logger.info("Status of Unified Marketer Admin Service is OK")
    return {
        "status": "OK",
        "timestamp": datetime.datetime.utcnow().isoformat()
    }

@app.get("/health", tags=["Public"])
async def health_check_alt():
    """Alternative health check endpoint"""
    return {
        "status": "healthy",
        "timestamp": datetime.datetime.utcnow().isoformat()
    }

@app.get("/ip-getter", tags=["Public"])
async def read_root(request: Request):
    """Get client IP address"""
    client_host = request.client.host
    client_scope = request.scope.get("client", None)
    logger.info(f"client host is {client_host}")
    logger.info(f"client scope is {client_scope}")

    return {"client_host": client_host, "client_scope": client_scope}

# ============ LOCAL AUTH ENDPOINTS ============

@app.post("/api/auth/register", response_model=UserResponse, tags=["Authentication (Local)"])
async def register_user(user_data: UserCreate):
    """Register a new user (Local auth)"""
    try:
        user = auth_system.register_user(
            username=user_data.username,
            email=user_data.email,
            password=user_data.password,
            full_name=user_data.full_name,
            roles=user_data.roles
        )

        return UserResponse(
            user_id=user["user_id"],
            username=user["username"],
            email=user["email"],
            full_name=user["full_name"],
            is_active=user["is_active"],
            roles=user["roles"],
            created_at=user["created_at"].isoformat()
        )
    except HTTPException as e:
        raise e
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/auth/login", response_model=TokenResponse, tags=["Authentication (Local)"])
async def login(form_data: OAuth2PasswordRequestForm = Depends()):
    """Login and get JWT tokens (Local auth)"""
    user = auth_system.authenticate_user(form_data.username, form_data.password)

    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Create tokens
    access_token = auth_system.create_access_token(
        data={"sub": user["user_id"], "username": user["username"]}
    )

    refresh_token = auth_system.create_refresh_token(
        data={"sub": user["user_id"], "username": user["username"]}
    )

    return TokenResponse(
        access_token=access_token,
        refresh_token=refresh_token,
        expires_in=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES * 60
    )

@app.post("/api/auth/refresh", response_model=TokenResponse, tags=["Authentication (Local)"])
async def refresh_token(refresh_token: str = Body(..., embed=True)):
    """Refresh access token using refresh token (Local auth)"""
    try:
        payload = auth_system.decode_token(refresh_token)
        if payload.get("type") != "refresh":
            raise HTTPException(status_code=400, detail="Invalid token type")

        user_id = payload.get("sub")
        user = auth_system.get_user_by_id(user_id)

        if not user:
            raise HTTPException(status_code=404, detail="User not found")

        # Create new access token
        access_token = auth_system.create_access_token(
            data={"sub": user["user_id"], "username": user["username"]}
        )

        # Create new refresh token (optional: rotate refresh token)
        new_refresh_token = auth_system.create_refresh_token(
            data={"sub": user["user_id"], "username": user["username"]}
        )

        return TokenResponse(
            access_token=access_token,
            refresh_token=new_refresh_token,
            expires_in=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES * 60
        )

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid refresh token: {str(e)}")

@app.post("/api/auth/logout", tags=["Authentication (Local)"])
async def logout(token: str = Body(..., embed=True)):
    """Logout by blacklisting token (Local auth)"""
    try:
        auth_system.blacklist_token(token)
        return {"message": "Successfully logged out"}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

# ============ PROTECTED ENDPOINTS (LOCAL) ============

@app.get("/api/auth/me", response_model=UserResponse, tags=["Authentication (Local)"])
async def get_current_user_info(current_user: dict = Depends(get_current_user)):
    """Get current user information (Local auth)"""
    return UserResponse(
        user_id=current_user["user_id"],
        username=current_user["username"],
        email=current_user["email"],
        full_name=current_user["full_name"],
        is_active=current_user["is_active"],
        roles=current_user["roles"],
        created_at=current_user["created_at"].isoformat()
    )

@app.get("/api/auth/permissions", tags=["Authentication (Local)"])
async def get_my_permissions(role_perm: dict = Depends(get_role_permissions)):
    """Get current user's permissions (Local auth)"""
    return {
        "user_id": role_perm.get("sub"),
        "permissions": role_perm.get("permissions", []),
        "roles": role_perm.get("roles", [])
    }

# ============ ADMIN ENDPOINTS (LOCAL) ============

@app.post("/api/admin/register-permissions", tags=["Admin (Local)"])
@authorize(["All.All.All", "MarketerAdmin.All.All"])  # Requires super admin
async def admin_register_permissions(role_perm: dict = Depends(get_role_permissions)):
    """Admin endpoint to register all permissions (Local auth)"""
    result = register_all_permissions_locally()
    return {
        **result,
        "executed_by": role_perm.get("sub")
    }

@app.post("/api/admin/assign-permission", tags=["Admin (Local)"])
@authorize(["All.All.All", "MarketerAdmin.User.Update"])
async def assign_permission_to_user(
    perm_req: PermissionRequest,
    role_perm: dict = Depends(get_role_permissions)
):
    """Assign a permission to a user (Local auth)"""
    # Find user by username
    target_user = None
    for user in auth_system.users_store.values():
        if user["username"] == perm_req.username:
            target_user = user
            break

    if not target_user:
        raise HTTPException(status_code=404, detail="User not found")

    # Add permission to user
    if "permissions" not in target_user:
        target_user["permissions"] = []

    if perm_req.permission not in target_user["permissions"]:
        target_user["permissions"].append(perm_req.permission)

    return {
        "message": f"Permission '{perm_req.permission}' assigned to '{perm_req.username}'",
        "assigned_by": role_perm.get("sub")
    }

@app.get("/api/admin/users", tags=["Admin (Local)"])
@authorize(["All.All.All", "MarketerAdmin.User.Read"])
async def list_all_users(role_perm: dict = Depends(get_role_permissions)):
    """List all users (admin only, Local auth)"""
    users = []
    for user in auth_system.users_store.values():
        users.append({
            "user_id": user["user_id"],
            "username": user["username"],
            "email": user["email"],
            "full_name": user["full_name"],
            "is_active": user["is_active"],
            "roles": user.get("roles", []),
            "permissions": auth_system.get_user_permissions(user["user_id"])
        })

    return {
        "users": users,
        "total": len(users)
    }

# ============ BUSINESS ENDPOINTS (Examples - Local) ============

@app.get("/api/marketers", tags=["Marketers (Local)"])
@authorize(["MarketerAdmin.Marketer.Read", "MarketerAdmin.Marketer.All", "All.All.All"])
async def get_marketers(role_perm: dict = Depends(get_role_permissions)):
    """Get marketers - requires Marketer.Read permission (Local auth)"""
    return {
        "message": "Access granted to marketers endpoint",
        "user": role_perm.get("sub"),
        "permissions_used": ["MarketerAdmin.Marketer.Read"],
        "data": []  # Your actual data here
    }

@app.post("/api/marketers", tags=["Marketers (Local)"])
@authorize(["MarketerAdmin.Marketer.Create", "MarketerAdmin.Marketer.All", "All.All.All"])
async def create_marketer(
    marketer_data: dict,
    role_perm: dict = Depends(get_role_permissions)
):
    """Create a marketer - requires Marketer.Create permission (Local auth)"""
    return {
        "message": "Marketer created successfully",
        "data": marketer_data,
        "created_by": role_perm.get("sub")
    }

@app.get("/api/factors", tags=["Factors (Local)"])
@authorize(["MarketerAdmin.Factor.Read", "MarketerAdmin.Factor.All", "All.All.All"])
async def get_factors(role_perm: dict = Depends(get_role_permissions)):
    """Get factors - requires Factor.Read permission (Local auth)"""
    return {
        "message": "Access granted to factors endpoint",
        "permissions_used": ["MarketerAdmin.Factor.Read"],
        "data": []
    }

@app.get("/api/accounting", tags=["Accounting (Local)"])
@authorize(["MarketerAdmin.Accounting.Read", "MarketerAdmin.Accounting.All", "All.All.All"])
async def get_accounting(role_perm: dict = Depends(get_role_permissions)):
    """Get accounting data - requires Accounting.Read permission (Local auth)"""
    return {
        "message": "Access granted to accounting endpoint",
        "permissions_used": ["MarketerAdmin.Accounting.Read"],
        "data": []
    }

@app.get("/api/admin/dashboard", tags=["Admin (Local)"])
@authorize(["All.All.All", "MarketerAdmin.All.All", "MarketerAdmin.Marketer.All"])
async def admin_dashboard(role_perm: dict = Depends(get_role_permissions)):
    """Admin dashboard - requires extensive permissions (Local auth)"""
    return {
        "message": "Welcome to admin dashboard",
        "user": role_perm.get("sub"),
        "permissions": role_perm.get("permissions", [])[:10],  # First 10
        "total_permissions": len(role_perm.get("permissions", []))
    }

# ============ INCLUDE OLD SYSTEM ROUTERS ============

# Add all old routers
app.include_router(marketer, prefix="", tags=["Old System - Marketers"])
app.include_router(marketer_relation, prefix="", tags=["Old System - Marketer Relations"])
# app.include_router(client_marketer, prefix="", tags=["Old System - Client Marketers"])
# app.include_router(client_user, prefix="", tags=["Old System - Client Users"])
# app.include_router(client_volume_and_fee, prefix="", tags=["Old System - Volume & Fee"])
# app.include_router(factor, prefix="", tags=["Old System - Factors"])
# app.include_router(marketer_ref_code, prefix="", tags=["Old System - Ref Codes"])
app.include_router(marketer_contract, prefix="", tags=["Old System - Contracts"])
app.include_router(marketer_contract_coefficient, prefix="", tags=["Old System - Coefficients"])
app.include_router(marketer_contract_deduction, prefix="", tags=["Old System - Deductions"])
app.include_router(user, prefix="", tags=["Old System - Users"])
# app.include_router(database, prefix="", tags=["Old System - Database"])
app.include_router(factors, prefix="", tags=["Old System - Factors (Main)"])
app.include_router(grpc_services, prefix="", tags=["Old System - gRPC"])
app.include_router(tbs_data_crawler, prefix="", tags=["Old System - TBS Crawler"])
# app.include_router(subuser, prefix="", tags=["Old System - Subusers"])

# ============ RUN APPLICATION ============

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host=settings.HOST,
        port=settings.PORT,
        reload=settings.DEBUG,
        log_level="info"
    )