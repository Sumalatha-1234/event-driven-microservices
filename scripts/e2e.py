import os
import sys
import time
import uuid
import httpx

gateway = os.getenv("GATEWAY_URL", "http://localhost:8000")
client_id = os.getenv("CLIENT_ID", "assignment-client")
client_secret = os.environ["CLIENT_SECRET"]

with httpx.Client(timeout=10) as client:
    for _ in range(30):
        try:
            if client.get(f"{gateway}/health/live").is_success: break
        except httpx.RequestError: pass
        time.sleep(1)
    else: sys.exit("Gateway did not become ready")

    token_response = client.post(f"{gateway}/auth/token", json={"client_id": client_id, "client_secret": client_secret})
    token_response.raise_for_status()
    headers = {"Authorization": f"Bearer {token_response.json()['access_token']}"}
    email = f"e2e-{uuid.uuid4().hex[:8]}@example.com"
    created = client.post(f"{gateway}/users", json={"name": "Alice", "email": email}, headers=headers)
    created.raise_for_status()
    user_id = created.json()["id"]
    for _ in range(20):
        result = client.get(f"{gateway}/notifications", params={"user_id": user_id}, headers=headers)
        result.raise_for_status()
        if result.json()["notifications"]:
            print(f"E2E passed: user {user_id} produced notification for {email}")
            break
        time.sleep(.5)
    else: sys.exit("Notification was not delivered")
