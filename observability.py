import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Dict

from fastapi import FastAPI, Request, Response
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST, start_http_server

from opentelemetry import trace, propagate
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor



# 1. PROMETHEUS МЕТРИКИ (Обязательные + Бизнес)

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["service", "method", "endpoint", "status"]
)
HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "method", "endpoint"]
)
ERRORS_TOTAL = Counter(
    "errors_total",
    "Total errors count",
    ["service", "type"]
)

# Бизнес-метрики для второго дашборда в Grafana
ORDERS_CREATED_TOTAL = Counter("orders_created_total", "Total orders created")
ORDERS_PAID_TOTAL = Counter("orders_paid_total", "Total orders paid")
ORDERS_CANCELLED_TOTAL = Counter("orders_cancelled_total", "Total orders cancelled")



# СТРУКТУРИРОВАННОЕ JSON-ЛОГИРОВАНИЕ

class JSONFormatter(logging.Formatter):
    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        trace_id = "00000000000000000000000000000000"
        span_context = trace.get_current_span().get_span_context()
        if span_context and span_context.is_valid:
            trace_id = format(span_context.trace_id, "032x")

        if hasattr(record, "trace_id") and record.trace_id:
            trace_id = record.trace_id

        log_record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service_name": self.service_name,
            "level": record.levelname,
            "trace_id": trace_id,
            "message": record.getMessage(),
        }
        if record.exc_info:
            log_record["exception"] = self.formatException(record.exc_info)

        return json.dumps(log_record, ensure_ascii=False)


def setup_logging(service_name: str) -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JSONFormatter(service_name))

    root_logger = logging.getLogger()
    root_logger.handlers = [handler]
    root_logger.setLevel(logging.INFO)

    for logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access", "grpc"):
        ext_logger = logging.getLogger(logger_name)
        ext_logger.handlers = [handler]
        ext_logger.propagate = False

    return logging.getLogger(service_name)



# OPENTELEMETRY + JAEGER (С PROPAGATION)

def setup_tracing(service_name: str):
    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)

    jaeger_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318/v1/traces")
    exporter = OTLPSpanExporter(endpoint=jaeger_endpoint)
    provider.add_span_processor(BatchSpanProcessor(exporter))

    trace.set_tracer_provider(provider)
    # Настраиваем W3C TraceContext propagation
    propagate.set_global_textmap(TraceContextTextMapPropagator())

    # Автоматическая передача trace_id во всех исходящих HTTP-запросах httpx
    HTTPXClientInstrumentor().instrument()
    return trace.get_tracer(service_name)


# Хелперы для ручной передачи trace_id через gRPC / RabbitMQ / Kafka
def inject_trace_context() -> Dict[str, str]:
    carrier: Dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


def extract_trace_context(carrier: Dict[str, str]):
    return propagate.extract(carrier)



# ЕДИНАЯ ИНИЦИАЛИЗАЦИЯ ДЛЯ FASTAPI И GRPC

def init_fastapi_observability(app: FastAPI, service_name: str):
    logger = setup_logging(service_name)
    tracer = setup_tracing(service_name)

    # Автоинструментация входящих запросов FastAPI (извлекает traceparent из заголовков)
    FastAPIInstrumentor.instrument_app(app, excluded_urls="/metrics")

    @app.middleware("http")
    async def prometheus_middleware(request: Request, call_next):
        if request.url.path == "/metrics":
            return await call_next(request)

        start_time = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        except Exception as exc:
            ERRORS_TOTAL.labels(service=service_name, type=type(exc).__name__).inc()
            raise
        finally:
            duration = time.perf_counter() - start_time
            endpoint = request.url.path
            HTTP_REQUESTS_TOTAL.labels(
                service=service_name,
                method=request.method,
                endpoint=endpoint,
                status=str(status_code)
            ).inc()
            HTTP_REQUEST_DURATION.labels(
                service=service_name,
                method=request.method,
                endpoint=endpoint
            ).observe(duration)
            if status_code >= 400:
                ERRORS_TOTAL.labels(service=service_name, type=f"HTTP_{status_code}").inc()

    @app.get("/metrics", include_in_schema=False)
    def metrics():
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return logger, tracer


def init_grpc_observability(service_name: str, metrics_port: int = 8001):
    logger = setup_logging(service_name)
    tracer = setup_tracing(service_name)
    start_http_server(metrics_port)
    logger.info(f"Prometheus metrics server started on port {metrics_port}")
    return logger, tracer
