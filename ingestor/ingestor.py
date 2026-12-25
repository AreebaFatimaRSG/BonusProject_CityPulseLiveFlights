import json, os, pathlib, shutil, datetime as dt, requests, pika, psycopg2
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

STAGING = pathlib.Path("staging/raw")
INBOX = pathlib.Path("inbox")
AIRPORTS = {"OPLA": (31.5216, 74.4036), "OPKC": (24.9065, 67.1608),
            "OPIS": (33.5607, 72.8289), "OPPS": (33.9939, 71.5146),
            "OPQT": (30.2514, 66.9378), "OPMT": (30.2032, 71.4191)}
TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"

RABBIT_URL = os.environ["RABBIT_URL"]
PG_DSN = os.environ["PG_DSN"]

def credentials():
    cid, secret = os.environ.get("OPENSKY_CLIENT_ID"), os.environ.get("OPENSKY_CLIENT_SECRET")
    if cid and secret:
        return cid, secret
    cred = json.load(open("credentials.json", encoding="utf-8-sig"))
    return cred["clientId"], cred["clientSecret"]

def stage_path(name, ext):
    now = dt.datetime.now(dt.timezone.utc)
    folder = STAGING / f"{now:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f"{name}_{now:%H%M%S}.{ext}", now

def save(source, content, ext="json"):
    path, _ = stage_path(source, ext)
    path.write_bytes(content)              # exactly as received
    return path

def ingest_opensky():
    cid, secret = credentials()
    t = requests.post(TOKEN_URL, data={"grant_type": "client_credentials",
        "client_id": cid, "client_secret": secret}, timeout=30)
    t.raise_for_status()
    r = requests.get("https://opensky-network.org/api/states/all",
        params=dict(lamin=23.3, lomin=60.5, lamax=37.5, lomax=78.0),
        headers={"Authorization": f"Bearer {t.json()['access_token']}"}, timeout=30)
    r.raise_for_status()
    return save("opensky", r.content)

def ingest_meteo():
    r = requests.get("https://api.open-meteo.com/v1/forecast", params={
        "latitude": ",".join(str(v[0]) for v in AIRPORTS.values()),
        "longitude": ",".join(str(v[1]) for v in AIRPORTS.values()),
        "current": "temperature_2m,wind_speed_10m,cloud_cover"}, timeout=30)
    r.raise_for_status()
    return save("meteo", r.content)

def ingest_csv():
    INBOX.mkdir(exist_ok=True)
    done = INBOX / "processed"
    done.mkdir(exist_ok=True)
    saved = []
    for f in sorted(INBOX.glob("*.csv")):
        path = save(f"csv_{f.stem}", f.read_bytes(), "csv")   # raw copy to staging
        now = dt.datetime.now(dt.timezone.utc)
        shutil.move(str(f), str(done / f"{now:%H%M%S}_{f.name}"))  # so it is picked only once
        saved.append(path)
    return saved

def register_batch(source, path):
    """batches table mein row banao aur queue mein message bhejo."""
    conn = psycopg2.connect(PG_DSN)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO batches (source, file_path) VALUES (%s, %s) RETURNING batch_id",
                (source, str(path).replace("\\", "/")))
            batch_id = cur.fetchone()[0]
    finally:
        conn.close()

    mq = pika.BlockingConnection(pika.URLParameters(RABBIT_URL))
    ch = mq.channel()
    ch.queue_declare("batches.dead", durable=True)
    ch.queue_declare("batches.raw", durable=True, arguments={
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "batches.dead"})
    ch.basic_publish(exchange="", routing_key="batches.raw",
        body=json.dumps({"batch_id": batch_id, "source": source,
                         "path": str(path).replace("\\", "/")}),
        properties=pika.BasicProperties(delivery_mode=2))
    mq.close()
    return batch_id

if __name__ == "__main__":
    sources = {"ingest_opensky": "opensky", "ingest_meteo": "meteo", "ingest_csv": "csv"}
    for fn in (ingest_csv, ingest_opensky, ingest_meteo):
        try:
            result = fn()
            paths = result if isinstance(result, list) else [result]
            if not paths:
                print("inbox: no new CSV files")
            for p in paths:
                bid = register_batch(sources[fn.__name__], p)
                print(f"saved: {p}  ->  batch {bid} queued")
        except Exception as e:
            print("FAILED:", fn.__name__, e)
        try:
           reg = CollectorRegistry()
           Gauge("ingest_last_success_timestamp", "Last run", registry=reg).set_to_current_time()
           push_to_gateway("pushgateway:9091", job="ingestor", registry=reg)
        except Exception as e:
         print("pushgateway:", e)