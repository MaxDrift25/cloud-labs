import os
import time
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
import psycopg
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

DB_NAME = os.getenv("DB_NAME", "courier")
DB_USER = os.getenv("DB_USER", "courier_app")
DB_PASSWORD = os.getenv("DB_PASSWORD", "courier_password")
WRITE_HOST = os.getenv("WRITE_DB_HOST", "primary")
READ_HOST = os.getenv("READ_DB_HOST", "standby")

REQUESTS = Counter("http_requests_total", "HTTP requests", ["path", "status"])
LATENCY = Histogram("http_request_duration_seconds", "HTTP request duration", ["path"])
READS = Counter("db_reads_total", "Successful reads from replica")
WRITES = Counter("db_writes_total", "Rows written to primary")
WRITE_ERRORS = Counter("db_write_errors_total", "Failed writes to primary")
REPLICA_LAG = Gauge("db_replication_lag_seconds", "Seconds since last replayed transaction on read node")
app = FastAPI(title="CourierHub PostgreSQL replication demo")


def connect(host):
    return psycopg.connect(host=host, port=5432, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, connect_timeout=3)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    started = time.perf_counter()
    response = await call_next(request)
    duration = time.perf_counter() - started
    if request.url.path != "/metrics":
        REQUESTS.labels(request.url.path, str(response.status_code)).inc()
        LATENCY.labels(request.url.path).observe(duration)
    return response


@app.get("/", response_class=HTMLResponse)
def home():
    return """<!doctype html><html><head><meta charset='utf-8'><title>CourierHub DB</title></head>
    <body style='font-family:Arial;max-width:900px;margin:40px auto'><h1>CourierHub — PostgreSQL replication</h1>
    <button onclick='call("/create")'>Создать заказ</button>
    <button onclick='call("/load?count=500")'>Налить 500 записей</button>
    <button onclick='call("/orders")'>Прочитать с реплики</button>
    <button onclick='call("/status")'>Статус БД</button><pre id='out'></pre>
    <script>async function call(p){let r=await fetch(p);document.getElementById('out').textContent='HTTP '+r.status+'\\n'+JSON.stringify(await r.json(),null,2);}</script></body></html>"""


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/create")
def create_order():
    try:
        with connect(WRITE_HOST) as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO orders (customer_name, total) VALUES (%s, %s) RETURNING id, customer_name, total, created_at", ("customer-demo", 1250.00))
                row = cur.fetchone()
        WRITES.inc()
        return {"written_to": WRITE_HOST, "order": {"id": row[0], "customer_name": row[1], "total": float(row[2]), "created_at": row[3].isoformat()}}
    except Exception as exc:
        WRITE_ERRORS.inc()
        return JSONResponse(status_code=503, content={"write_error": str(exc), "write_host": WRITE_HOST})


@app.get("/load")
def load(count: int = 500):
    count = max(1, min(count, 5000))
    try:
        with connect(WRITE_HOST) as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO orders (customer_name, total) SELECT 'load-' || g, MOD(g, 100) + 1 FROM generate_series(1, %s) AS g", (count,))
        WRITES.inc(count)
        return {"written_to": WRITE_HOST, "rows_inserted": count}
    except Exception as exc:
        WRITE_ERRORS.inc()
        return JSONResponse(status_code=503, content={"write_error": str(exc), "write_host": WRITE_HOST})


@app.get("/orders")
def list_orders():
    try:
        with connect(READ_HOST) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id, customer_name, total, created_at FROM orders ORDER BY id DESC LIMIT 50")
                rows = cur.fetchall()
                cur.execute("SELECT CASE WHEN pg_is_in_recovery() AND pg_last_wal_receive_lsn() > pg_last_wal_replay_lsn() THEN COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())), 0) ELSE 0 END")
                lag = float(cur.fetchone()[0])
        REPLICA_LAG.set(lag)
        READS.inc()
        return {"read_from": READ_HOST, "replication_lag_seconds": round(lag, 3), "count_returned": len(rows), "orders": [{"id": r[0], "customer_name": r[1], "total": float(r[2]), "created_at": r[3].isoformat()} for r in rows]}
    except Exception as exc:
        return JSONResponse(status_code=503, content={"read_error": str(exc), "read_host": READ_HOST})


@app.get("/status")
def status():
    result = {}
    for role, host in (("write", WRITE_HOST), ("read", READ_HOST)):
        try:
            with connect(host) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_is_in_recovery(), (SELECT count(*) FROM orders)")
                    recovery, count = cur.fetchone()
            result[role] = {"host": host, "in_recovery": recovery, "orders": count}
        except Exception as exc:
            result[role] = {"host": host, "error": str(exc)}
    return result


app.mount("/metrics", make_asgi_app())
