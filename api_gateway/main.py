import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx
import jwt
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, EmailStr, Field

USER_URL = os.getenv("USER_SERVICE_URL", "http://localhost:8001")
NOTIF_URL = os.getenv("NOTIF_SERVICE_URL", "http://localhost:8002")
USER_KEY = os.getenv("USER_SERVICE_API_KEY", "")
NOTIF_KEY = os.getenv("NOTIF_SERVICE_API_KEY", "")
JWT_SECRET = os.getenv("JWT_SECRET", "")
CLIENT_ID = os.getenv("CLIENT_ID", "")
CLIENT_SECRET = os.getenv("CLIENT_SECRET", "")
ALGORITHM = "HS256"
bearer = HTTPBearer()


class Credentials(BaseModel):
    client_id: str
    client_secret: str


class UserCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    email: EmailStr


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not all((USER_KEY, NOTIF_KEY, JWT_SECRET, CLIENT_ID, CLIENT_SECRET)):
        raise RuntimeError("All gateway secrets must be configured")
    app.state.http = httpx.AsyncClient(timeout=httpx.Timeout(5, connect=2), limits=httpx.Limits(max_connections=100))
    yield
    await app.state.http.aclose()


app = FastAPI(title="Microservices API Gateway", version="1.0.0", lifespan=lifespan,
              description="Public API. Obtain a bearer token from POST /auth/token.")


def authenticate(credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    try:
        payload = jwt.decode(credentials.credentials, JWT_SECRET, algorithms=[ALGORITHM], audience="microservices-api")
        return payload["sub"]
    except (jwt.PyJWTError, KeyError) as exc:
        raise HTTPException(401, "Invalid or expired access token", headers={"WWW-Authenticate": "Bearer"}) from exc


async def proxy(method: str, url: str, key: str, **kwargs):
    try:
        response = await app.state.http.request(method, url, headers={"x-api-key": key}, **kwargs)
    except httpx.RequestError as exc:
        raise HTTPException(503, "Upstream service unavailable") from exc
    if response.status_code >= 400:
        detail = response.json().get("detail", "Upstream request failed") if response.headers.get("content-type", "").startswith("application/json") else "Upstream request failed"
        raise HTTPException(response.status_code, detail)
    return response.json()


@app.get("/health/live", include_in_schema=False)
async def live(): return {"status": "ok"}


@app.post("/auth/token")
async def token(data: Credentials):
    if not (secrets.compare_digest(data.client_id, CLIENT_ID) and secrets.compare_digest(data.client_secret, CLIENT_SECRET)):
        raise HTTPException(401, "Invalid client credentials")
    now = datetime.now(timezone.utc)
    access_token = jwt.encode({"sub": data.client_id, "aud": "microservices-api", "iat": now, "exp": now + timedelta(minutes=30)}, JWT_SECRET, algorithm=ALGORITHM)
    return {"access_token": access_token, "token_type": "bearer", "expires_in": 1800}


@app.post("/users", status_code=201, dependencies=[Depends(authenticate)])
async def create_user(data: UserCreate):
    return await proxy("POST", f"{USER_URL}/users", USER_KEY, json=data.model_dump(mode="json"))


@app.get("/users/{user_id}", dependencies=[Depends(authenticate)])
async def get_user(user_id: int):
    return await proxy("GET", f"{USER_URL}/users/{user_id}", USER_KEY)


@app.get("/notifications", dependencies=[Depends(authenticate)])
async def notifications(user_id: Optional[int] = None, limit: int = Query(50, ge=1, le=100)):
    params = {"limit": limit}
    if user_id is not None: params["user_id"] = user_id
    return await proxy("GET", f"{NOTIF_URL}/notifications", NOTIF_KEY, params=params)
