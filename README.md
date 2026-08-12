# Reliable event-driven microservices

A submission-ready example with a FastAPI gateway, User Service, Notification Service, and NATS JetStream. HTTP is used only from clients/gateway to services; **User Service and Notification Service communicate exclusively through asynchronous NATS events**.

## Architecture

```mermaid
flowchart LR
  C[Client] -->|HTTPS + JWT| G[API Gateway]
  G -->|HTTP + service API key| U[User Service]
  G -->|HTTP + service API key| NS[Notification Service]
  U -->|atomic transaction| UD[(Users + Outbox)]
  U -->|users.created.v1| N[(NATS JetStream)]
  N -->|durable pull / explicit ACK| NS
  NS --> ND[(Notifications + event IDs)]
```

The gateway is the only published container port. Backend services and NATS live on a private Docker network. Creating a user and its outbox event occurs in one database transaction. A worker retries unpublished events and supplies `Nats-Msg-Id` for broker deduplication. The notification consumer uses explicit acknowledgements, redelivery, a durable consumer, and a unique event ID for idempotency. Malformed messages go to `users.created.dlq`. This produces at-least-once delivery with effectively-once database effects.

All application containers run as a non-root user.

## Run locally

Requirements: Docker Desktop with Compose v2 and Python 3 (only for the optional E2E script).

```bash
copy .env.example .env
# Edit .env and replace every change-me value with a strong random secret.
docker compose up --build -d
docker compose ps
```

OpenAPI/Swagger is at http://localhost:8000/docs. To stop without deleting durable data, run `docker compose down`. Add `-v` only when you intentionally want to erase local broker and database volumes.

## Try the API

PowerShell:

```powershell
$body = @{client_id='assignment-client'; client_secret='<value from .env>'} | ConvertTo-Json
$token = (Invoke-RestMethod -Method Post -Uri http://localhost:8000/auth/token -ContentType application/json -Body $body).access_token
$headers = @{Authorization="Bearer $token"}
Invoke-RestMethod -Method Post -Uri http://localhost:8000/users -Headers $headers -ContentType application/json -Body '{"name":"Alice","email":"alice@example.com"}'
Start-Sleep 2
Invoke-RestMethod -Uri http://localhost:8000/notifications -Headers $headers
```

Automated smoke test (with the same environment value):

```powershell
$env:CLIENT_SECRET='<value from .env>'
pip install httpx
python scripts/e2e.py
```

## API

| Method | Path | Authentication | Description |
|---|---|---|---|
| POST | `/auth/token` | Client ID/secret body | Returns a 30-minute JWT |
| POST | `/users` | Bearer JWT | Creates a user; `201`, `409`, or validation error |
| GET | `/users/{id}` | Bearer JWT | Retrieves a user |
| GET | `/notifications?user_id=&limit=` | Bearer JWT | Lists notifications (limit 1–100) |
| GET | `/health/live` | None | Gateway liveness |

Example create body: `{"name":"Alice","email":"alice@example.com"}`. FastAPI publishes the complete OpenAPI contract at `/openapi.json`.

## Security and production notes

- Secrets are mandatory environment variables, compared safely, excluded from Git, and never included in events/logs. JWTs expire after 30 minutes.
- Local Compose uses token-authenticated NATS on a private network. In production, terminate TLS at the ingress, enable NATS TLS plus per-service NKey/JWT accounts with subject-level permissions, and use a secret manager rather than `.env`.
- SQLite keeps the assignment easy to run. For horizontal scaling, use managed PostgreSQL for each service (separate ownership), run multiple stateless gateway/service replicas, and use row locking (`FOR UPDATE SKIP LOCKED`) in the outbox publisher.
- Apply rate limiting/WAF at ingress, rotate credentials, disable internal OpenAPI in production, export structured logs/metrics/traces, alert on outbox age, consumer lag, redeliveries, and DLQ depth, and define DLQ replay procedures.
- Event subjects and payloads are versioned. Consumers should remain backward compatible; schema registry/contract tests are the next step.

## Failure behavior

If NATS is down, user creation still commits the user plus outbox row and publishing resumes after reconnection. If the consumer crashes before ACK, JetStream redelivers; the `event_id` uniqueness check prevents a duplicate notification. Readiness fails while the broker is unavailable, while liveness remains available for restarts and diagnosis.

## Repository layout

```text
api_gateway/           Public JWT API and protected service proxy
user_service/          Users, transactional outbox, JetStream publisher
notification_service/ Durable idempotent JetStream consumer
scripts/e2e.py         End-to-end smoke test
docker-compose.yml     Local production-like orchestration
```
