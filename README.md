# LogSentinel — Real-Time Distributed Log & Anomaly Monitor

A containerized, real-time observability platform that ingests structured JSON microservice logs via FastAPI, buffers high-throughput events with Redis Streams, detects latency and error-rate anomalies using an unsupervised **Isolation Forest** model, and pushes live alerts to a WebSocket dashboard.

## Architecture

```text
Microservices (simulator/load_gen.py)
        │  HTTP POST /ingest/batch
        ▼
Ingestion API (FastAPI) ──► Redis Streams (logs:stream)
                                    │
                                    ▼
                        ML Detector (Isolation Forest)
                          • 1-sec rolling windows
                          • Features: throughput, error rate, avg & p95 latency
                                    │
                                    ▼
                     Redis Pub/Sub (alerts:channel) + History
                                    │
                                    ▼
                  Live Dashboard (FastAPI WebSockets + Chart.js)