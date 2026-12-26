# SkyTraffic: live flight tracker over Pakistan

A live data pipeline: **collect, stage, queue, transform, store, stream.**
OpenSky planes, Open-Meteo airport weather and a CSV inbox are collected every 2 minutes, saved raw,
cleaned by 4 parallel workers, stored in PostgreSQL and pushed to a live map over a WebSocket.
Prometheus and Grafana show the health of the pipeline.

Team: Sehrish (2025-AI-373) pipeline side, Zainab (2025-AI-380) serving side. See `docs/VIVA_NOTES.md`.

## Run it

You need Docker Desktop (Docker Compose v2). Nothing else.

```bash
cp .env.example .env          # then put your own OpenSky client id/secret in .env
docker compose up --build     # first start takes a few minutes (it builds the image)
```

No OpenSky account or no internet? Set `MOCK_MODE=true` in `.env`. The ingestor then replays
`samples/opensky_sample.json`, and the "Replay saved data" button works either way.

| What | Where |
|---|---|
| **Live map** | http://localhost:8080 |
| **Grafana health dashboard** (opens by itself, no login) | http://localhost:3000 |
| RabbitMQ UI (guest / guest) | http://localhost:15672 |
| Prometheus | http://localhost:9090 |
| API docs | http://localhost:8000/docs |

Stop: `Ctrl+C`, then `docker compose down`. Start again from nothing (wipes the database):
`docker compose down -v`. **Do this whenever `db/init.sql` changes**, because Postgres only runs it on an empty volume.

## What runs (11 containers)

| Service | Job |
|---|---|
| `ingestor` | every 2 min: OpenSky + Open-Meteo + `inbox/` CSVs. Saves raw files to `staging/raw/<date>/`, one RabbitMQ message per file. Never cleans. |
| `csv-simulator` | drops a messy CSV into `inbox/` |
| `rabbitmq` | queue `batches.raw`, dead-letter queue `batches.dead` |
| `worker` x4 | identical replicas: validate, standardise, convert units, range-check, de-duplicate, enrich, flag anomalies, write to Postgres, publish to Redis |
| `postgres` | clean data and the batch log |
| `redis` | pub/sub channel `flights.live` and the last known position per plane |
| `api` | FastAPI: REST for the map + WebSocket `/ws` that pushes every Redis event to every browser |
| `flight-ui` | nginx serving the map page, proxying `/api` and `/ws` to the API |
| `pushgateway` | the ingestor exits too fast to be scraped, so it pushes its numbers here |
| `prometheus` | scrapes workers (found through Docker DNS), RabbitMQ and the Pushgateway every 15 s |
| `grafana` | dashboard + 3 alert rules, loaded from files at startup |

## Live demo script

1. `docker compose up --build`, open the map (`:8080`) and Grafana (`:3000`).
2. **Live map.** Planes move with every update. Click a plane for its card and altitude chart.
3. **Anomaly.** Press **Simulate altitude drop**. A CSV with a falling plane goes through inbox, queue, a worker, Postgres and Redis. The alert flashes, the plane turns red, the chart shows the drop. (A second press works too: every press uses a new plane.)
4. **Pause stream** freezes the browser only; the pipeline keeps storing. Resume reloads the latest data. **Drop connection** closes the WebSocket and the page reconnects by itself.
5. **Scaling.**
   ```bash
   docker compose up -d --scale worker=1      # one worker
   ```
   Press **Burst: 30 batches**, so a backlog builds (watch *Queue depth* and *Batches per worker* in Grafana). Then:
   ```bash
   docker compose up -d --scale worker=4      # four workers drain it much faster
   ```
6. **Fault tolerance.** Press **Burst: 30 batches** again, and while workers are busy kill one mid-batch:
   ```bash
   docker kill $(docker compose ps -q worker | head -n 1)
   ```
   Grafana *Workers up* drops and `WorkerDown` fires. (To also see `QueueBacklog`, which needs more than 20 waiting for 2 minutes, run `curl -X POST "localhost:8000/demo/burst?n=200"` with one worker.) RabbitMQ re-delivers the unfinished batch to another worker (manual ack happens only after the database commit), and the restart policy brings the container back. Prove nothing was lost (30 batches queued = 30 batches `done`):
   ```bash
   curl -s localhost:8000/batches | python3 -m json.tool      # every batch ends as "done"
   ```
   The footer of the map also shows `batches: N done / 0 waiting / 0 failed`.
7. **Idempotency.** Press **Replay saved data** twice: the row count stays the same (`UNIQUE (icao24, source, observed_at)` + `INSERT ... ON CONFLICT DO UPDATE`).

## Files

```
docker-compose.yml        all 11 services
Dockerfile                one image used by ingestor, worker, csv-simulator and api
requirements.txt          python packages
.env.example              copy to .env (never commit .env)
db/init.sql               tables, UNIQUE keys, indexes
api/main.py               FastAPI: REST + WebSocket + Redis listener + demo buttons
flight-ui/index.html      the live map (plain HTML/SVG/JS, no external libraries)
flight-ui/nginx.conf      static files + proxy to the API
monitoring/push_ingest_metrics.py   ingestor -> Pushgateway
prometheus/prometheus.yml           scrape config
grafana/provisioning/     data source, dashboard loader, 3 alert rules
grafana/dashboards/pipeline.json    the health dashboard
rabbitmq/                 enables the Prometheus plugin + per-queue metrics
ingestor/ worker/ csv-simulator/    pipeline code (Sehrish)
```

## The contract between the two halves

* Redis channel **`flights.live`**, JSON: `{"positions": [ ...clean rows... ], "anomalies": [ ... ]}` (published by `worker.py` after the database commit).
* Redis key `last:<icao24>` holds the last position of a plane (used by the anomaly rules).
* Worker metrics on port 8000: `batches_processed_total`, `batches_failed_total`, `batch_processing_seconds`, `rows_written_total`, `worker_busy`.
* RabbitMQ message: `{"batch_id", "source", "file_path"}` on queue `batches.raw` (the API's demo buttons use the same format as the ingestor).

## Troubleshooting

* **Map is empty:** nothing has been processed yet. Press *Replay saved data*, or wait for the first ingestor run (up to 2 minutes).
* **"Cannot reach the API" banner:** `docker compose ps`; look at `docker compose logs api`.
* **Grafana queue panels show 0 / no data:** check http://localhost:9090/targets: `rabbitmq` should be UP.
* **Port already in use:** stop whatever uses 5432, 5672, 6379, 8000, 8080, 3000 or 9090, or change the left side of the `ports:` entries.
* **Changed `db/init.sql` but nothing changed:** `docker compose down -v` first.
