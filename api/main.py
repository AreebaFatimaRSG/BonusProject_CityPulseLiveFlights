import asyncio, json, os
import psycopg2, redis.asyncio as aioredis
from fastapi.staticfiles import StaticFiles
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()
PG_DSN = os.environ["PG_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
clients: set[WebSocket] = set()

LATEST_SQL = """
SELECT DISTINCT ON (icao24) icao24, callsign, lat, lon, altitude_ft, speed_kmh,
       heading_compass, nearest_airport, on_ground, observed_at
FROM flights
WHERE observed_at > now() - interval '30 minutes'
ORDER BY icao24, observed_at DESC
"""


def latest_flights():
    conn = psycopg2.connect(PG_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute(LATEST_SQL)
            cols = [c[0] for c in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        conn.close()
    for r in rows:
        r["observed_at"] = r["observed_at"].isoformat()
    return rows


@app.get("/api/flights")
def flights():
    return latest_flights()


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    await websocket.accept()
    clients.add(websocket)
    try:
        await websocket.send_json({"type": "snapshot",
                                   "flights": await asyncio.to_thread(latest_flights)})
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(websocket)


async def redis_listener():
    r = aioredis.from_url(REDIS_URL)
    pubsub = r.pubsub()
    await pubsub.subscribe("flights.updated")
    async for msg in pubsub.listen():
        if msg["type"] != "message":
            continue
        event = json.loads(msg["data"])
        if event.get("source") != "opensky":
            continue
        data = {"type": "snapshot", "flights": await asyncio.to_thread(latest_flights)}
        for c in list(clients):
            try:
                await c.send_json(data)
            except Exception:
                clients.discard(c)


@app.on_event("startup")
async def startup():
    asyncio.create_task(redis_listener())
    app.mount("/", StaticFiles(directory="static", html=True), name="static")