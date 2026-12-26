# SkyTraffic — Live Pakistan Airspace Radar & Data Pipeline

An end-to-end real-time flight-tracking and anomaly-detection data pipeline monitoring Pakistan's airspace: **collect, stage, queue, transform, store, stream, and observe.**

Live aircraft positions from **OpenSky**, airport weather from **Open-Meteo**, and simulated flight CSVs are ingested every 2 minutes, staged raw, queued via **RabbitMQ**, processed in parallel by **4 Python workers**, persisted in **PostgreSQL**, and streamed over **Redis Pub/Sub + FastAPI WebSockets** to an interactive **Pakistan Radar Dashboard**. The entire stack is containerized with **Docker Compose** and monitored with **Pushgateway**, **Prometheus**, and **Grafana**.

**Team:** Sehrish (`2025-AI-373`) — Data Pipeline · Zainab (`2025-AI-380`) — Serving, UI & Observability

---

## Architecture Overview

```
OpenSky API ──┐
Open-Meteo ───┼──▶ ingestor ──▶ staging/raw/ ──▶ RabbitMQ (batches.raw)
CSV Simulator ┘       │                              │
                      ▼                              ▼ (4 parallel replicas)
                 Pushgateway                   worker (x4)
                      │                        ├─ validate, clean, enrich
                      │                        ├─ detect anomalies
                      ▼                        ├─ write to PostgreSQL
                 Prometheus ◀── /metrics ──────┴─ publish to Redis (flights.live)
                      │                                      │
                      ▼                                      ▼
                   Grafana                         FastAPI (/api + /ws)
                                                             │
                                                             ▼
                                                   flight-ui (Nginx :8080)
```

---

## Quick Start

You only need **Docker Desktop** (Docker Compose v2).

1. Create a `.env` file in the project root (never commit `.env`):
   ```env
   POSTGRES_USER=skytraffic
   POSTGRES_PASSWORD=skytraffic
   POSTGRES_DB=skytraffic
   RABBITMQ_USER=guest
   RABBITMQ_PASS=guest
   OPENSKY_CLIENT_ID=your_client_id
   OPENSKY_CLIENT_SECRET=your_client_secret
   MOCK_MODE=false
   ```
   > **No OpenSky credentials or offline?** Set `MOCK_MODE=true` to replay `samples/opensky_sample.json`. The **Replay saved data** button in the dashboard also works anytime.

2. Build and start all 11 services (**14 containers**):
   ```bash
   docker compose up --build
   ```

3. Open the services:

| Service | URL |
|---|---|
| **Live Pakistan Radar Dashboard** | http://localhost:8080 |
| **Grafana Pipeline Dashboard** (auto-provisioned, no login) | http://localhost:3000 |
| **Prometheus Targets & Metrics** | http://localhost:9090 |
| **Pushgateway** | http://localhost:9091 |
| **RabbitMQ Management UI** (`guest` / `guest`) | http://localhost:15672 |
| **FastAPI Interactive Docs** | http://localhost:8000/docs |

4. Stop / Reset:
   - Stop: `docker compose down`
   - Full reset (wipes Postgres volume — run after changing `db/init.sql`): `docker compose down -v`

---

## Services (11 Services · 14 Running Containers)

| Service | Replicas | Role |
|---|---|---|
| `ingestor` | 1 | Polls OpenSky, Open-Meteo, and `inbox/` every 2 min; stages raw files in `staging/raw/<date>/`; publishes batch jobs to RabbitMQ; pushes `ingestor_runs_total` & batch metrics to Pushgateway. |
| `csv-simulator` | 1 | Periodically drops simulated flight CSV files into `inbox/`. |
| `rabbitmq` | 1 | Message broker with durable queue `batches.raw`, dead-letter queue `batches.dead`, and Prometheus plugin enabled. |
| `worker` | **4** | Parallel consumers: validate, standardize units, range-check, deduplicate, enrich with nearest airport, detect anomalies (`ALTITUDE_DROP`, `STEEP_DESCENT`, `SQUAWK_7500/7600/7700`), upsert to PostgreSQL, publish to Redis, and expose `/metrics` on port `8000`. |
| `postgres` | 1 | Stores cleaned flight positions, anomalies, airport reference data, weather, and batch audit logs. |
| `redis` | 1 | Pub/Sub channel `flights.live` for real-time updates + `last:<icao24>` cache for anomaly comparison. |
| `api` | 1 | FastAPI backend serving REST endpoints (`/api/flights`, `/api/trails`, `/api/anomalies`, `/api/weather`, `/api/airports`, `/api/stats`, demo triggers) and live WebSocket `/ws`. |
| `flight-ui` | 1 | Nginx serving the custom Pakistan Radar Dashboard and reverse-proxying `/api` and `/ws` to `api`. |
| `pushgateway` | 1 | Receives batch metrics pushed by the short-lived `ingestor` runs (`monitoring/push_ingest_metrics.py`). |
| `prometheus` | 1 | Scrapes `prometheus`, `worker` (via Docker DNS), `api`, `rabbitmq`, and `pushgateway` every `5s`. |
| `grafana` | 1 | Auto-provisioned 15-panel health dashboard (4 rows) + 3 alert rules. |

---

## Dashboard Features (`flight-ui`)

- **Live Pakistan Airspace Map:** Full scrollable SVG map with zoom/pan, altitude color coding (`<12k ft`, `12k–25k ft`, `>25k ft`, on ground, anomaly), and realistic commercial airliner icons rotated to heading.
- **Projected Heading Path:** Clicking any aircraft draws an animated dotted forward trajectory showing the aligned airport ahead (with distance & ETA) or compass heading.
- **Left-Docked Telemetry Panel:** Displays callsign, ICAO24, airline, altitude, speed, heading, vertical rate, flight phase, nearest airport weather, and a live **Altitude Profile** chart.
- **Live Alerts & KPIs:** Top ribbon showing `Planes in the air`, `Planes on ground`, `Alerts detected`, and `Avg altitude`, plus a clickable **Live Alerts** feed and **Airport Weather** strip.
- **Built-in Demo Controls:** `Simulate altitude drop`, `Replay saved data`, `Pause stream`, `Burst: 30 batches`, and `Drop connection` (auto-reconnect test).

---

## Live Demo & Verification Steps

1. **Live Tracking:** Open http://localhost:8080 and click **Replay saved data** (or wait for the next live poll). Click any plane to inspect its dotted heading line, details card, and altitude chart.
2. **Anomaly Detection:** Click **Simulate altitude drop** — a falling-plane CSV flows through `inbox/` → RabbitMQ → worker → PostgreSQL → Redis → WebSocket, flashing a critical alert and highlighting the drop on the chart.
3. **Resilience & Auto-Reconnect:** Click **Pause stream** (freezes UI while pipeline keeps storing) or **Drop connection** (WebSocket reconnects automatically).
4. **Horizontal Scaling:**
   ```bash
   docker compose up -d --scale worker=1   # press "Burst: 30 batches" and watch queue build in Grafana
   docker compose up -d --scale worker=4   # watch 4 workers drain the backlog rapidly
   ```
5. **Fault Tolerance:** Kill one worker mid-burst — RabbitMQ redelivers unacknowledged batches to the remaining workers (manual ack happens only after DB commit) and Docker restarts the container.
6. **Idempotency:** Pressing **Replay saved data** twice keeps row counts identical via `UNIQUE (icao24, source, observed_at)` and `INSERT ... ON CONFLICT DO UPDATE`.

---

## Project Structure

```text
├── Dockerfile                       # Shared Python 3.12 image (EXPOSE 8000, HEALTHCHECK, CMD)
├── docker-compose.yml               # 11 services (14 containers with 4 workers)
├── requirements.txt                 # Python dependencies
├── api/main.py                      # FastAPI REST API, WebSocket /ws, Redis subscriber, demo triggers
├── csv-simulator/simulate.py        # Simulated CSV generator for inbox/
├── db/init.sql                      # PostgreSQL schema, unique constraints, indexes
├── flight-ui/                       # Pakistan Radar Dashboard (index.html) + Nginx config
├── grafana/                         # Auto-provisioned datasource, 15-panel dashboard & alert rules
├── ingestor/ingest.py               # OpenSky + Open-Meteo + inbox/ collector
├── monitoring/push_ingest_metrics.py# Pushgateway metrics & persistent ingestor_runs_total counter
├── prometheus/prometheus.yml        # 5s scrape config for worker, api, rabbitmq, pushgateway
├── rabbitmq/                        # RabbitMQ config & Prometheus plugin setup
├── samples/opensky_sample.json      # Recorded OpenSky snapshot for offline/replay demos
├── worker/                          # Cleaning, enrichment, anomaly detection, DB write, Redis publish
├── inbox/                           # Runtime CSV inbox (ignored in Git)
└── staging/                         # Runtime raw JSON staging (ignored in Git)
```

---

## Troubleshooting

- **Map shows no flights yet:** Click **Replay saved data** in the bottom bar, or wait up to 2 minutes for the ingestor's next poll.
- **"Cannot reach the API" banner:** Run `docker compose ps` and check `docker compose logs api`.
- **Port already in use:** Stop any local process using `5432`, `5672`, `6379`, `8000`, `8080`, `3000`, `9090`, or `9091`.
- **Prometheus / Grafana shows no data:** Check http://localhost:9090/targets to verify all 5 scrape jobs (`prometheus`, `worker`, `api`, `rabbitmq`, `pushgateway`) are `UP`.
