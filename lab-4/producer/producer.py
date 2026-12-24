import json
import os
import uuid
from datetime import datetime, timezone
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from confluent_kafka import Producer
from prometheus_client import Counter, make_asgi_app

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "courier.orders")
producer = Producer({"bootstrap.servers": BOOTSTRAP})
PRODUCED = Counter("kafka_messages_produced_total", "Messages produced")
app = FastAPI(title="CourierHub order-service")

@app.get("/", response_class=HTMLResponse)
def home():
    return """<!doctype html><html><head><meta charset='utf-8'><title>Order service</title></head>
    <body style='font-family:Arial;max-width:760px;margin:40px auto'><h1>CourierHub — order-service</h1>
    <button onclick='createOrder()'>Создать заказ</button><pre id='out'></pre>
    <script>async function createOrder(){let r=await fetch('/create-order',{method:'POST'});document.getElementById('out').textContent=JSON.stringify(await r.json(),null,2);}</script></body></html>"""

@app.post("/create-order")
def create_order():
    order_id = str(uuid.uuid4())[:8]
    payload = {"event": "order.created", "order_id": order_id, "customer_id": "customer-17", "pickup": "магазин на Невском", "delivery": "адрес клиента", "created_at": datetime.now(timezone.utc).isoformat()}
    delivered = []
    producer.produce(TOPIC, key=order_id, value=json.dumps(payload, ensure_ascii=False), on_delivery=lambda err, msg: delivered.append((err, msg)))
    producer.flush(10)
    if not delivered or delivered[0][0]:
        return {"status": "error", "detail": str(delivered[0][0]) if delivered else "delivery timeout"}
    msg = delivered[0][1]
    PRODUCED.inc()
    return {"status": "published", "topic": msg.topic(), "order": payload, "partition": msg.partition(), "offset": msg.offset()}

@app.get("/health")
def health():
    return {"status": "ok"}

app.mount("/metrics", make_asgi_app())
