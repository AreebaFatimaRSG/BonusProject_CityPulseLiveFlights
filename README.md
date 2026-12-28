# City Pulse: Live Flights

A data pipeline that collects live flight and weather data for the region around Pakistan, processes it through a message queue with several workers, and shows it on a live map.
## Project Overview

City Pulse is a real-time data engineering project that collects flight and weather data around Pakistan. It processes this data using RabbitMQ workers, stores it in PostgreSQL, and displays flight information on a live interactive map.

## Architecture

```
OpenSky API, Open-Meteo API, airports CSV
        |
   Ingestor (cron, every 5 minutes) --> staging files + batches table
        |
   RabbitMQ: batches.raw --(3 failed attempts)--> batches.dead
        |
   Workers (x4) --> PostgreSQL --> Redis event
                                       |
                              FastAPI (REST + WebSocket) --> live map

Monitoring: workers, RabbitMQ and Pushgateway --> Prometheus --> Grafana
```

## Tools

Docker Compose, Python, RabbitMQ, PostgreSQL, Redis, FastAPI, Leaflet, Prometheus, Pushgateway, Grafana.
## Why This Project Matters

City Pulse demonstrates how real-time data pipelines work in practical scenarios. It helps process flight data efficiently, prevents duplicate records, handles failed messages, and provides live visualization. It also demonstrates distributed processing, API development, database management, and system monitoring.

## Project structure

```
api/          FastAPI service and live map page
db/           database schema
ingestor/     data collection (cron)
worker/       queue consumers
monitoring/   Prometheus, Grafana and RabbitMQ config
docker-compose.yml
```

## Setup

Requirements: Docker Desktop, an internet connection and an OpenSky API client.

1. Create a `.env` file in the project root (never commit it):

```
RABBITMQ_USER=
RABBITMQ_PASS=
POSTGRES_USER=
POSTGRES_PASSWORD=
POSTGRES_DB=
OPENSKY_CLIENT_ID=
OPENSKY_CLIENT_SECRET=
```

2. Create an `inbox/` folder and put `airports.csv` in it (columns `icao,name,city,lat,lon`). Without it, flights have no nearest airport.

3. Start everything:

```
docker compose up -d --build --scale worker=4
```

4. Stop (data is kept):

```
docker compose stop
```

## Links

| Service | Address |
|---|---|
| Live map | http://localhost:8000 |
| Latest flights (JSON) | http://localhost:8000/api/flights |
| Grafana (default login admin / admin) | http://localhost:3000 |
| Prometheus alerts | http://localhost:9090/alerts |
| RabbitMQ (login from `.env`) | http://localhost:15672 |

## Features

- **Decoupling:** the ingestor and the workers communicate only through the queue and the database.
- **Reliability:** a message is acknowledged only after the database commit. A batch is tried 3 times, then moved to `batches.dead`.
- **Idempotency:** primary keys `(icao24, observed_at)` and `(airport_icao, observed_at)` with `ON CONFLICT DO NOTHING` prevent duplicate rows.
- **Scaling:** workers can be scaled with `--scale worker=N`.
- **Live dashboard:** updates over WebSocket, with a city filter (200 km radius).
- **Congestion alert:** the map page warns when more than 45 aircraft are within 200 km of an airport.
- **Monitoring:** Grafana dashboard and three Prometheus alerts (`WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`).


## Test results

| Test | Result |
|---|---|
| Stop one worker | "Workers up" fell from 4 to 3 |
| Scaling: 600 replayed messages | 1 worker: 25.7 s, 4 workers: 6.2 s |
| Replay one batch | Flights stayed at 5138 (no duplicates) |
| Batch with a missing file | Status `failed` after 3 attempts, 1 message in `batches.dead` |
| Fresh copy with a new database | Map showed flights and the dashboard loaded automatically |

## Known limitations

- The bounding box also covers parts of India, so some flights are far from the nearest Pakistani airport.
- The map shows only flights seen in the last 30 minutes.
- The congestion alert is shown only on the map page, not in Prometheus.
- `batches_failed_total` counts every failed attempt, not only dead-lettered batches.
- `WorkerDown` expects 4 workers and does not fire if all workers are down.
  ## Future Improvements

- Improve flight coverage across the region.
- Add more weather details to the dashboard.
- Introduce additional monitoring alerts.
- Improve airport filtering and map visualization.
