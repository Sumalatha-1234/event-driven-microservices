import asyncio
import json
import logging
import os
import secrets
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, status
from nats.aio.client import Client as NATS
from nats.errors import NoServersError
from pydantic import BaseModel, EmailStr, Field as PydanticField
from sqlalchemy import UniqueConstraint
from sqlmodel import Field, Session, SQLModel, create_engine, select

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("user-service")
NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
NATS_TOKEN = os.getenv("NATS_TOKEN", "")
API_KEY = os.getenv("USER_SERVICE_API_KEY", "")
DB_URL = os.getenv("USER_DB_URL", "sqlite:///./data/users.db")
engine = create_engine(DB_URL, connect_args={"check_same_thread": False})
nc = NATS()
js = None
stop_event = asyncio.Event()


class User(SQLModel, table=True):
    __table_args__ = (UniqueConstraint("email"),)
    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(max_length=100)
    email: str = Field(index=True, max_length=254)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class OutboxEvent(SQLModel, table=True):
    id: str = Field(primary_key=True)
    subject: str
    payload: str
    published_at: Optional[datetime] = None
    attempts: int = 0


class UserCreate(BaseModel):
    name: str = PydanticField(min_length=1, max_length=100)
    email: EmailStr


def require_api_key(x_api_key: str = Header(default="")):
    if not API_KEY or not secrets.compare_digest(x_api_key, API_KEY):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid service credential")


async def connect_nats():
    global js
    while not stop_event.is_set():
        try:
            if not nc.is_connected:
                await nc.connect(servers=[NATS_URL], token=NATS_TOKEN or None,
                                 max_reconnect_attempts=-1, reconnect_time_wait=2)
            js = nc.jetstream()
            try:
                await js.add_stream(name="USERS", subjects=["users.>"], storage="file")
            except Exception as exc:
                if "stream name already in use" not in str(exc).lower():
                    log.debug("Stream create skipped: %s", exc)
            return
        except (NoServersError, OSError) as exc:
            log.warning("NATS unavailable: %s", exc)
            await asyncio.sleep(2)


async def outbox_worker():
    while not stop_event.is_set():
        if js is None or not nc.is_connected:
            await connect_nats()
        with Session(engine) as session:
            rows = session.exec(select(OutboxEvent).where(OutboxEvent.published_at == None).limit(50)).all()  # noqa: E711
        for event in rows:
            try:
                await js.publish(event.subject, event.payload.encode(), headers={"Nats-Msg-Id": event.id})
                with Session(engine) as session:
                    current = session.get(OutboxEvent, event.id)
                    if current:
                        current.published_at = datetime.now(timezone.utc)
                        current.attempts += 1
                        session.add(current)
                        session.commit()
            except Exception as exc:
                log.warning("Publish failed for %s: %s", event.id, exc)
                with Session(engine) as session:
                    current = session.get(OutboxEvent, event.id)
                    if current:
                        current.attempts += 1
                        session.add(current)
                        session.commit()
                break
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=1)
        except asyncio.TimeoutError:
            pass


@asynccontextmanager
async def lifespan(_: FastAPI):
    if not API_KEY:
        raise RuntimeError("USER_SERVICE_API_KEY must be set")
    os.makedirs(os.path.dirname(DB_URL.removeprefix("sqlite:///")) or ".", exist_ok=True)
    SQLModel.metadata.create_all(engine)
    stop_event.clear()
    task = asyncio.create_task(outbox_worker())
    yield
    stop_event.set()
    await task
    if nc.is_connected:
        await nc.drain()


app = FastAPI(title="User Service", version="1.0.0", lifespan=lifespan)


@app.get("/health/live", include_in_schema=False)
async def live():
    return {"status": "ok"}


@app.get("/health/ready", include_in_schema=False)
async def ready():
    if not nc.is_connected:
        raise HTTPException(503, "Message broker unavailable")
    return {"status": "ready"}


@app.post("/users", status_code=201, dependencies=[Depends(require_api_key)])
async def create_user(data: UserCreate):
    event_id = str(uuid.uuid4())
    try:
        with Session(engine) as session:
            user = User(name=data.name.strip(), email=str(data.email).lower())
            session.add(user)
            session.flush()
            payload = json.dumps({"event_id": event_id, "event_type": "user.created", "occurred_at": datetime.now(timezone.utc).isoformat(), "data": {"id": user.id, "name": user.name, "email": user.email}})
            session.add(OutboxEvent(id=event_id, subject="users.created.v1", payload=payload))
            session.commit()
            session.refresh(user)
    except Exception as exc:
        if "unique" in str(exc).lower():
            raise HTTPException(409, "A user with this email already exists") from exc
        raise
    return {"id": user.id, "name": user.name, "email": user.email, "created_at": user.created_at}


@app.get("/users/{user_id}", dependencies=[Depends(require_api_key)])
async def get_user(user_id: int):
    with Session(engine) as session:
        user = session.get(User, user_id)
    if not user:
        raise HTTPException(404, "User not found")
    return user
