import random
import time
import uuid
from datetime import datetime, timezone
import urllib.request
import json

INGEST_URL = "http://localhost:8000/ingest/batch"

SERVICES = ["auth-service", "payment-api", "orders-db"]
NORMAL_MESSAGES = {
    "auth-service": ["JWT validated", "User session refreshed", "Login successful"],
    "payment-api": ["Payment authorized", "Invoice generated", "Webhook delivered"],
    "orders-db": ["Order record inserted", "Inventory checked", "Query completed"],
}
ERROR_MESSAGES = {
    "auth-service": ["Token verification timeout", "Redis session store unreachable"],
    "payment-api": ["Upstream gateway 502 Bad Gateway", "Card processor timeout"],
    "orders-db": ["Database deadlock detected", "Connection pool exhausted"],
}


def generate_event(anomaly: bool = False) -> dict:
    service = random.choice(SERVICES)
    if anomaly:
        level = random.choice(["ERROR", "CRITICAL"])
        status_code = random.choice([500, 502, 503, 504])
        latency_ms = random.uniform(650.0, 2500.0)
        message = random.choice(ERROR_MESSAGES[service])
    else:
        level = random.choices(["INFO", "WARN", "ERROR"], weights=[88, 9, 3])[0]
        status_code = 200 if level == "INFO" else (429 if level == "WARN" else 500)
        latency_ms = random.uniform(15.0, 140.0)
        message = random.choice(NORMAL_MESSAGES[service])

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service_name": service,
        "level": level,
        "message": message,
        "latency_ms": round(latency_ms, 2),
        "status_code": status_code,
        "correlation_id": str(uuid.uuid4())[:12],
        "metadata": {"region": "ap-south-1", "anomaly_injected": anomaly},
    }


def send_batch(logs: list) -> dict:
    body = json.dumps({"logs": logs}).encode("utf-8")
    req = urllib.request.Request(
        INGEST_URL,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main():
    print("Starting LogSentinel traffic simulator... Press Ctrl+C to stop.")
    tick = 0
    while True:
        tick += 1
        # Inject an anomaly spike for 3 ticks out of every 20
        is_anomaly = (tick % 20) in (15, 16, 17)
        batch_size = random.randint(15, 30) if is_anomaly else random.randint(5, 12)
        logs = [generate_event(anomaly=is_anomaly) for _ in range(batch_size)]

        try:
            res = send_batch(logs)
            mode = "ANOMALY SPIKE" if is_anomaly else "normal"
            print(f"[Tick {tick:03d}] Sent {res['count']:02d} logs ({mode})")
        except Exception as exc:
            print(f"[Tick {tick:03d}] Failed to send batch: {exc}")

        time.sleep(1.0)


if __name__ == "__main__":
    main()