import csv, json, math, os, time, datetime as dt
import pika, psycopg2, redis
from prometheus_client import start_http_server, Counter, Histogram, Gauge

RABBIT_URL = os.environ["RABBIT_URL"]
PG_DSN = os.environ["PG_DSN"]
MAX_ATTEMPTS = 3
METEO_ORDER = ["OPLA", "OPKC", "OPIS", "OPPS", "OPQT", "OPMT"]
COMPASS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]

PROCESSED = Counter("batches_processed", "Batches done")
FAILED = Counter("batches_failed", "Batches failed")
ROWS = Counter("rows_written", "Rows written")
BUSY = Gauge("worker_busy", "1 while processing")
TIME = Histogram("batch_processing_seconds", "Time per batch")


def connect_db():
    for _ in range(30):
        try:
            return psycopg2.connect(PG_DSN)
        except psycopg2.OperationalError:
            time.sleep(2)
    raise SystemExit("database nahi mila")


def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(a))


def altitude_band(alt_m, on_ground):
    if on_ground:
        return "ground"
    if alt_m is None:
        return None
    if alt_m < 3000:
        return "low"
    if alt_m < 7000:
        return "mid"
    return "cruise"


def process_csv(cur, path, bid):
    with open(path, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    n = 0
    for r in rows:
        cur.execute(
            "INSERT INTO airports (icao, name, city, lat, lon) VALUES (%s,%s,%s,%s,%s) "
            "ON CONFLICT (icao) DO NOTHING",
            (r["icao"], r["name"], r["city"], float(r["lat"]), float(r["lon"])))
        n += cur.rowcount
    return n


def process_meteo(cur, path, bid):
    data = json.load(open(path, encoding="utf-8"))
    if isinstance(data, dict):
        data = [data]
    n = 0
    for code, item in zip(METEO_ORDER, data):
        c = item.get("current") or {}
        if not c.get("time"):
            continue
        observed = dt.datetime.fromisoformat(c["time"]).replace(tzinfo=dt.timezone.utc)
        cur.execute(
            "INSERT INTO weather (airport_icao, observed_at, temperature_c, wind_kmh, cloud_pct, batch_id) "
            "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (airport_icao, observed_at) DO NOTHING",
            (code, observed, c.get("temperature_2m"), c.get("wind_speed_10m"),
             c.get("cloud_cover"), bid))
        n += cur.rowcount
    return n


def process_opensky(cur, path, bid):
    data = json.load(open(path, encoding="utf-8"))
    states = data.get("states") or []
    cur.execute("SELECT icao, lat, lon FROM airports")
    airports = cur.fetchall()
    n = 0
    for s in states:
        icao24, callsign, country = s[0], (s[1] or "").strip() or None, s[2]
        ts = s[3] or s[4]
        lon, lat = s[5], s[6]
        if not icao24 or ts is None or lat is None or lon is None:
            continue
        on_ground = bool(s[8])
        alt_m = s[7]
        speed_kmh = round(s[9] * 3.6, 1) if s[9] is not None else None
        heading = s[10]
        alt_ft = round(alt_m * 3.28084) if alt_m is not None else None
        compass = COMPASS[round(heading / 45) % 8] if heading is not None else None
        nearest, dist = None, None
        for code, alat, alon in airports:
            d = haversine_km(lat, lon, alat, alon)
            if dist is None or d < dist:
                nearest, dist = code, d
        observed = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc)
        cur.execute(
            "INSERT INTO flights (icao24, observed_at, callsign, origin_country, lat, lon, "
            "altitude_m, altitude_ft, altitude_band, speed_kmh, heading_deg, heading_compass, "
            "on_ground, nearest_airport, airport_km, batch_id) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT (icao24, observed_at) DO NOTHING",
            (icao24, observed, callsign, country, lat, lon, alt_m, alt_ft,
             altitude_band(alt_m, on_ground), speed_kmh, heading, compass, on_ground,
             nearest, round(dist, 1) if dist is not None else None, bid))
        n += cur.rowcount
    return n


HANDLERS = {"csv": process_csv, "meteo": process_meteo, "opensky": process_opensky}
db = connect_db()
cache = redis.Redis.from_url(os.environ["REDIS_URL"])


def on_message(ch, method, props, body):
    msg = json.loads(body)
    bid, source, path = msg["batch_id"], msg["source"], msg["path"]
    with db.cursor() as cur:
        cur.execute("UPDATE batches SET status='processing', attempts=attempts+1 "
                    "WHERE batch_id=%s RETURNING attempts", (bid,))
        attempts = cur.fetchone()[0]
    db.commit()
    BUSY.set(1)
    try:
        with TIME.time():
            with db.cursor() as cur:
                rows = HANDLERS[source](cur, path, bid)
                cur.execute("UPDATE batches SET status='done', finished_at=now() WHERE batch_id=%s", (bid,))
            db.commit()
        PROCESSED.inc()
        ROWS.inc(rows)
        ch.basic_ack(method.delivery_tag)
        try:
            cache.publish("flights.updated", json.dumps(
                {"batch_id": bid, "source": source, "new_rows": rows}))
        except Exception:
            pass
        print(f"batch {bid} ({source}): done, {rows} new rows", flush=True)
    except Exception as e:
        db.rollback()
        FAILED.inc()
        final = attempts >= MAX_ATTEMPTS
        with db.cursor() as cur:
            cur.execute("UPDATE batches SET status=%s, finished_at=CASE WHEN %s THEN now() END "
                        "WHERE batch_id=%s", ("failed" if final else "pending", final, bid))
        db.commit()
        print(f"batch {bid} ({source}): error {e!r} (attempt {attempts})", flush=True)
        ch.basic_nack(method.delivery_tag, requeue=not final)
    finally:
        BUSY.set(0)
start_http_server(8000)
while True:
    try:
        mq = pika.BlockingConnection(pika.URLParameters(RABBIT_URL))
        ch = mq.channel()
        ch.queue_declare("batches.dead", durable=True)
        ch.queue_declare("batches.raw", durable=True, arguments={
            "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "batches.dead"})
        ch.basic_qos(prefetch_count=1)
        ch.basic_consume("batches.raw", on_message)
        print("worker waiting...", flush=True)
        ch.start_consuming()
    except pika.exceptions.AMQPConnectionError:
        time.sleep(3)