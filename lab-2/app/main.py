import asyncio
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from prometheus_client import Counter, Histogram, make_asgi_app
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode

LOG_PATH = Path("/app/logs/app.jsonl")
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

provider = TracerProvider(resource=Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", "courier-api")}))
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318/v1/traces"))))
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("courier-api")

REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "path", "status"])
ERRORS = Counter("http_errors_total", "HTTP 5xx errors", ["method", "path"])
LATENCY = Histogram("http_request_duration_seconds", "HTTP request duration", ["method", "path"], buckets=(0.05, 0.1, 0.2, 0.5, 0.8, 1.0, 2.0, 5.0))

app = FastAPI(title="CourierHub API")


def write_log(level: str, message: str, **fields):
    span_context = trace.get_current_span().get_span_context()
    trace_id = f"{span_context.trace_id:032x}" if span_context.is_valid else None
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "message": message,
        "trace_id": trace_id,
        **fields,
    }
    line = json.dumps(record, ensure_ascii=False)
    print(line, flush=True)
    with LOG_PATH.open("a", encoding="utf-8") as file:
        file.write(line + "\n")


@app.middleware("http")
async def record_metrics(request: Request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)
    started = time.perf_counter()
    response = await call_next(request)
    duration = time.perf_counter() - started
    path = request.url.path
    REQUESTS.labels(request.method, path, str(response.status_code)).inc()
    if response.status_code >= 500:
        ERRORS.labels(request.method, path).inc()
    LATENCY.labels(request.method, path).observe(duration)
    write_log("ERROR" if response.status_code >= 500 else "INFO", "http_request", method=request.method, path=path, status=response.status_code, duration_seconds=round(duration, 4))
    return response


@app.get("/", response_class=HTMLResponse)
async def home():
    return """<!doctype html><html><head><meta charset='utf-8'><title>CourierHub API</title></head>
    <body style='font-family:Arial;max-width:760px;margin:40px auto'>
    <h1>CourierHub — лабораторный API</h1><p>Мониторинг: метрики, логи и трейсы.</p>
    <button onclick="call('/orders')">Получить заказы</button>
    <button onclick="call('/slow')">Создать задержку</button>
    <button onclick="call('/error')">Создать ошибку</button>
    <button onclick="call('/load')">Нагрузка</button><pre id='out'></pre>
    <script>async function call(p){let r=await fetch(p);document.getElementById('out').textContent='HTTP '+r.status+'\\n'+await r.text();}</script>
    </body></html>"""


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/orders")
async def orders():
    return {"orders": [{"id": 101, "status": "created"}, {"id": 102, "status": "assigned"}]}


@app.get("/slow")
async def slow():
    with tracer.start_as_current_span("slow-dependency") as span:
        await asyncio.sleep(2)
        span.set_attribute("demo.delay_seconds", 2)
    return {"status": "slow response", "delay_seconds": 2}


@app.get("/error")
async def error():
    with tracer.start_as_current_span("forced-error") as span:
        span.set_status(Status(StatusCode.ERROR, "simulated error"))
        write_log("ERROR", "simulated_error", error="This is an intentional lab error")
    return JSONResponse(status_code=500, content={"error": "intentional lab error"})


@app.get("/load")
async def load():
    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=10) as client:
        for _ in range(30):
            await client.get("/orders")
    return {"generated_requests": 30}


app.mount("/metrics", make_asgi_app())
FastAPIInstrumentor.instrument_app(app)
