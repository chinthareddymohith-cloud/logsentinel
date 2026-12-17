import os
import json
import time
from datetime import datetime, timezone
from collections import Counter

import numpy as np
import redis
from sklearn.ensemble import IsolationForest

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
STREAM_NAME = os.getenv("STREAM_NAME", "logs:stream")
ALERT_CHANNEL = os.getenv("ALERT_CHANNEL", "alerts:channel")
ALERT_HISTORY_KEY = os.getenv("ALERT_HISTORY_KEY", "alerts:history")
WINDOW_SECONDS = float(os.getenv("WINDOW_SECONDS", "1.0"))
WARMUP_WINDOWS = int(os.getenv("WARMUP_WINDOWS", "12"))


def connect_redis() -> redis.Redis:
    while True:
        try:
            client = redis.Redis(
                host=REDIS_HOST,
                port=REDIS_PORT,
                decode_responses=True,
            )
            client.ping()
            print(f"[Detector] Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
            return client
        except Exception as exc:
            print(f"[Detector] Waiting for Redis... ({exc})")
            time.sleep(2)


def extract_features(events: list[dict]) -> tuple[list[float], dict]:
    count = len(events)
    if count == 0:
        return [0.0, 0.0, 0.0, 0.0], {
            "count": 0,
            "error_rate": 0.0,
            "avg_latency_ms": 0.0,
            "p95_latency_ms": 0.0,
            "top_services": {},
        }

    latencies = []
    errors = 0
    services = Counter()

    for data in events:
        latencies.append(float(data.get("latency_ms", 0.0)))
        level = data.get("level", "INFO")
        if level in ("ERROR", "CRITICAL"):
            errors += 1
        services[data.get("service_name", "unknown")] += 1

    error_rate = errors / count
    avg_latency = float(np.mean(latencies))
    p95_latency = float(np.percentile(latencies, 95))

    features = [float(count), error_rate, avg_latency, p95_latency]
    summary = {
        "count": count,
        "error_rate": round(error_rate, 3),
        "avg_latency_ms": round(avg_latency, 2),
        "p95_latency_ms": round(p95_latency, 2),
        "top_services": dict(services.most_common(3)),
    }
    return features, summary


def main():
    r = connect_redis()
    last_id = "$"  # Start reading only new incoming logs

    training_buffer: list[list[float]] = []
    model: IsolationForest | None = None

    print(
        f"[Detector] Listening on stream '{STREAM_NAME}'. "
        f"Collecting {WARMUP_WINDOWS} baseline windows to train Isolation Forest..."
    )

    while True:
        window_start = time.time()
        window_events: list[dict] = []

        # Collect events for WINDOW_SECONDS
        while time.time() - window_start < WINDOW_SECONDS:
            remaining_ms = max(100, int((WINDOW_SECONDS - (time.time() - window_start)) * 1000))
            response = r.xread({STREAM_NAME: last_id}, block=remaining_ms, count=500)
            if not response:
                continue
            for _, messages in response:
                for msg_id, data in messages:
                    last_id = msg_id
                    window_events.append(data)

        if not window_events:
            continue

        features, summary = extract_features(window_events)

        # Phase 1: Warm-up / baseline learning
        if model is None:
            # Skip obvious massive spikes during initial baseline learning
            if summary["error_rate"] < 0.25:
                training_buffer.append(features)
                print(
                    f"[Warmup {len(training_buffer):02d}/{WARMUP_WINDOWS}] "
                    f"logs={summary['count']} err={summary['error_rate']:.1%} "
                    f"avg_lat={summary['avg_latency_ms']}ms"
                )
            if len(training_buffer) >= WARMUP_WINDOWS:
                model = IsolationForest(
                    n_estimators=100,
                    contamination=0.08,
                    random_state=42,
                )
                model.fit(np.array(training_buffer))
                print("[Detector] Isolation Forest trained! Live anomaly detection ACTIVE.")
            continue

        # Phase 2: Live anomaly scoring
        X = np.array([features])
        prediction = int(model.predict(X)[0])  # 1 = normal, -1 = anomaly
        score = float(model.decision_function(X)[0])

        is_anomaly = prediction == -1

        if is_anomaly:
            severity = "CRITICAL" if summary["error_rate"] >= 0.4 else "WARNING"
            alert = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "severity": severity,
                "anomaly_score": round(score, 4),
                "metrics": summary,
                "reason": (
                    f"Unusual traffic detected: {summary['count']} logs/s, "
                    f"{summary['error_rate']:.1%} errors, "
                    f"{summary['avg_latency_ms']}ms avg latency"
                ),
            }
            payload = json.dumps(alert)
            r.publish(ALERT_CHANNEL, payload)
            r.lpush(ALERT_HISTORY_KEY, payload)
            r.ltrim(ALERT_HISTORY_KEY, 0, 99)  # Keep latest 100 alerts
            print(f"[ALERT - {severity}] score={score:.4f} | {alert['reason']}")
        else:
            print(
                f"[Normal] score={score:.4f} | logs={summary['count']} "
                f"err={summary['error_rate']:.1%} avg_lat={summary['avg_latency_ms']}ms"
            )


if __name__ == "__main__":
    main()