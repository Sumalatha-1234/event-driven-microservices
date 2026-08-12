import asyncio
import json
import logging
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from nats.aio.client import Client as NATS
from nats.js.api import AckPolicy, ConsumerConfig
from sqlmodel import Field, Session, SQLModel, create_engine, select

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("notification-service")
NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
NATS_TOKEN = os.getenv("NATS_TOKEN", "")
API_KEY = os.getenv("NOTIF_SERVICE_API_KEY", "")
DB_URL = os.getenv("NOTIF_DB_URL", "sqlite:///./data/notifications.db")
engine = create_engine(DB_URL, connect_args={"check_same_thread": False})
nc = NATS()
consumer_task = None


class Notification(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    event_id: str = Field(unique=True, index=True)
    user_id: int = Field(index=True)
    recipient: str
    message: str
    status: str = "queued"
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


def require_api_key(x_api_key: str = Header(default="")):
    if not API_KEY or not secrets.compare_digest(x_api_key, API_KEY):
        raise HTTPException(401, "Invalid service credential")


async def process(msg):
    try:
        envelope = json.loads(msg.data)
        data = envelope["data"]
        with Session(engine) as session:
            if session.exec(select(Notification).where(Notification.event_id == envelope["event_id"])).first():
                await msg.ack()
                return
            session.add(Notification(event_id=envelope["event_id"], user_id=data["id"], recipient=data["email"], message=f"Welcome {data['name']}!"))
            session.commit()
        await msg.ack()
    except (KeyError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        log.error("Malformed event sent to dead-letter subject: %s", exc)
        await nc.publish("users.created.dlq", msg.data)
        await msg.ack()
    except Exception:
        log.exception("Event processing failed; requesting redelivery")
        await msg.nak(delay=2)


async def consume():
    while True:
        try:
            if not nc.is_connected:
                await nc.connect(servers=[NATS_URL], token=NATS_TOKEN or None, max_reconnect_attempts=-1, reconnect_time_wait=2)
            js = nc.jetstream()
            config = ConsumerConfig(
                durable_name="notification-service-v1",
                ack_policy=AckPolicy.EXPLICIT,
                ack_wait=30,
                max_deliver=5,
            )
            sub = await js.subscribe(
                "users.created.v1",
                config=config,
                manual_ack=True,
            )
            async for msg in sub.messages:
                await process(msg)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log.warning("Consumer reconnecting after error: %s", exc)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global consumer_task
    if not API_KEY:
        raise RuntimeError("NOTIF_SERVICE_API_KEY must be set")
    os.makedirs(os.path.dirname(DB_URL.removeprefix("sqlite:///")) or ".", exist_ok=True)
    SQLModel.metadata.create_all(engine)
    consumer_task = asyncio.create_task(consume())
    yield
    consumer_task.cancel()
    try:
        await consumer_task
    except asyncio.CancelledError:
        pass
    if nc.is_connected:
        await nc.drain()


app = FastAPI(title="Notification Service", version="1.0.0", lifespan=lifespan)


@app.get("/health/live", include_in_schema=False)
async def live(): return {"status": "ok"}


@app.get("/health/ready", include_in_schema=False)
async def ready():
    if not nc.is_connected: raise HTTPException(503, "Message broker unavailable")
    return {"status": "ready"}


@app.get("/notifications", dependencies=[Depends(require_api_key)])
async def list_notifications(user_id: Optional[int] = None, limit: int = Query(50, ge=1, le=100)):
    with Session(engine) as session:
        statement = select(Notification).order_by(Notification.id.desc()).limit(limit)
        if user_id is not None: statement = statement.where(Notification.user_id == user_id)
        rows = session.exec(statement).all()
    return {"notifications": rows}
