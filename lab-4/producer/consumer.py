import json
import os
import threading
import time
from collections import deque
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from confluent_kafka import Consumer
from prometheus_client import Counter, Histogram, make_asgi_app

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "courier.orders")
GROUP = os.getenv("KAFKA_GROUP_ID", "picker-group")
INSTANCE = os.getenv("CONSUMER_INSTANCE", "picker-1")
DELAY = float(os.getenv("PROCESSING_DELAY_SECONDS", "0.4"))
CONSUMED = Counter("kafka_messages_consumed_total", "Messages consumed", ["instance"])
PROCESSING = Histogram("kafka_consumer_processing_seconds", "Consumer processing duration", ["instance"])
processed = deque(maxlen=50)
stop_event = threading.Event()
worker = None
app = FastAPI(title=f"CourierHub {INSTANCE}")


def consume_loop():
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP, "auto.offset.reset": "earliest", "enable.auto.commit": True})
    consumer.subscribe([TOPIC])
    while not stop_event.is_set():
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(str(message.error()), flush=True)
            continue
        started = time.perf_counter()
        time.sleep(DELAY)
        duration = time.perf_counter() - started
        try:
            payload = json.loads(message.value().decode("utf-8"))
        except Exception:
            payload = {"raw": message.value().decode("utf-8", errors="replace")}
        item = {"instance": INSTANCE, "topic": message.topic(), "partition": message.partition(), "offset": message.offset(), "payload": payload, "processing_seconds": round(duration, 3)}
        processed.appendleft(item)
        CONSUMED.labels(INSTANCE).inc()
        PROCESSING.labels(INSTANCE).observe(duration)
        print(json.dumps(item, ensure_ascii=False), flush=True)
    consumer.close()

@app.on_event("startup")
def start_worker():
    global worker
    stop_event.clear()
    worker = threading.Thread(target=consume_loop, daemon=True)
    worker.start()

@app.on_event("shutdown")
def stop_worker():
    stop_event.set()
    if worker:
        worker.join(timeout=3)

@app.get("/", response_class=HTMLResponse)
def home():
    return f"""<!doctype html><html><head><meta charset='utf-8'><title>{INSTANCE}</title></head>
    <body style='font-family:Arial;max-width:900px;margin:40px auto'><h1>CourierHub — {INSTANCE}</h1>
    <p>Consumer group: {GROUP}</p><pre id='out'>Ожидание сообщений...</pre>
    <script>async function refresh(){{let r=await fetch('/status');document.getElementById('out').textContent=JSON.stringify(await r.json(),null,2);}}refresh();setInterval(refresh,2000);</script></body></html>"""

@app.get("/status")
def status():
    return {"instance": INSTANCE, "group": GROUP, "processed": list(processed)}

@app.get("/health")
def health():
    return {"status": "ok", "instance": INSTANCE}

app.mount("/metrics", make_asgi_app())
