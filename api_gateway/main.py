import os
import time
import itertools
from contextlib import asynccontextmanager
from typing import Dict, List, Tuple
import jwt
import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from observability import init_fastapi_observability

JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-docker-compose-secret-key")
JWT_ALGORITHM = "HS256"

WINDOW_SECONDS = 15 * 60
GENERAL_LIMIT = int(os.getenv("GENERAL_LIMIT", "100000"))
LOGIN_LIMIT = int(os.getenv("LOGIN_LIMIT", "100000"))

rate_limit_store: Dict[Tuple[str, str], List[float]] = {}

AUTH_SERVICE_URL = "http://auth:8000"
CATALOG_URLS = ["http://catalog-1:8000", "http://catalog-2:8000"]
CATALOG_INSTANCES = itertools.cycle(CATALOG_URLS)
CATALOG_UNHEALTHY_UNTIL: Dict[str, float] = {}
ORDER_SERVICE_URL = "http://order-service:8000"

INVENTORY_SERVICE_URL = "http://inventory-service:8000"
REVIEW_SERVICE_URL = "http://review-service:8000"
GRAPHQL_GATEWAY_URL = "http://graphql-gateway:8000"


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(10.0, connect=0.2),
        limits=httpx.Limits(max_connections=300, max_keepalive_connections=100)
    )
    yield
    await app.state.http_client.aclose()


app = FastAPI(
    title="API Gateway",
    version="1.0.0",
    description="Центральный шлюз безопасности: JWT-аутентификация, Rate Limiting и проксирование",
    lifespan=lifespan
)

logger, tracer = init_fastapi_observability(app, "api-gateway")


def get_healthy_catalog_candidates() -> List[str]:
    now = time.time()
    healthy = [u for u in CATALOG_URLS if CATALOG_UNHEALTHY_UNTIL.get(u, 0) <= now]
    if not healthy:
        healthy = list(CATALOG_URLS)
    primary = next(CATALOG_INSTANCES)
    if primary in healthy:
        return [primary] + [u for u in healthy if u != primary]
    return healthy


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)

    client_ip = request.client.host if request.client else "unknown"
    path = request.url.path
    now = time.time()

    if path.endswith("/auth/login") and request.method == "POST":
        bucket = "login"
        max_requests = LOGIN_LIMIT
    else:
        bucket = "general"
        max_requests = GENERAL_LIMIT

    key = (client_ip, bucket)
    timestamps = [ts for ts in rate_limit_store.get(key, []) if now - ts < WINDOW_SECONDS]
    reset_time = int(timestamps[0] + WINDOW_SECONDS) if timestamps else int(now + WINDOW_SECONDS)

    if len(timestamps) >= max_requests:
        logger.warning(f"Rate limit exceeded for IP {client_ip} on bucket {bucket}")
        headers = {
            "X-RateLimit-Limit": str(max_requests),
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": str(reset_time)
        }
        return JSONResponse(
            status_code=429,
            content={"detail": "Too Many Requests: превышен лимит запросов"},
            headers=headers
        )

    timestamps.append(now)
    rate_limit_store[key] = timestamps
    remaining = max(0, max_requests - len(timestamps))

    response: Response = await call_next(request)
    response.headers["X-RateLimit-Limit"] = str(max_requests)
    response.headers["X-RateLimit-Remaining"] = str(remaining)
    response.headers["X-RateLimit-Reset"] = str(reset_time)
    return response


def validate_jwt_and_extract_headers(request: Request) -> Dict[str, str]:
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        raise ValueError("Отсутствует или неверный формат заголовка Authorization: Bearer <token>")

    token = auth_header.split(" ", 1)[1].strip()
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise ValueError("Срок действия JWT истек (Token expired)")
    except jwt.PyJWTError:
        raise ValueError("Невалидная подпись или формат JWT")

    user_id = payload.get("sub")
    role = payload.get("role")
    if not user_id or not role:
        raise ValueError("В токене отсутствуют обязательные claims (sub, role)")

    return {"X-User-Id": str(user_id), "X-User-Role": str(role)}


async def forward_request(request: Request, target_base_url: str, target_path: str, extra_headers: Dict[str, str] = None) -> Response:
    url = f"{target_base_url}{target_path}"
    if request.url.query:
        url = f"{url}?{request.url.query}"

    headers = {
        k: v for k, v in request.headers.items()
        if k.lower() not in ("host", "content-length", "x-user-id", "x-user-role")
    }
    if extra_headers:
        headers.update(extra_headers)

    body = await request.body()
    logger.info(f"Forwarding {request.method} {target_path} -> {target_base_url}")

    client: httpx.AsyncClient = request.app.state.http_client
    try:
        proxy_res = await client.request(
            method=request.method,
            url=url,
            headers=headers,
            content=body
        )
        excluded_headers = {"content-encoding", "content-length", "transfer-encoding", "connection"}
        res_headers = {k: v for k, v in proxy_res.headers.items() if k.lower() not in excluded_headers}
        return Response(content=proxy_res.content, status_code=proxy_res.status_code, headers=res_headers)
    except httpx.RequestError as exc:
        logger.error(f"Upstream connection error to {url}: {exc}")
        return JSONResponse(status_code=502, content={"detail": f"Ошибка связи с внутренним сервисом: {exc}"})


@app.api_route("/auth/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy_auth(path: str, request: Request):
    return await forward_request(request, AUTH_SERVICE_URL, f"/auth/{path}")


@app.api_route("/api/catalog/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy_catalog(path: str, request: Request):
    if path in ("docs", "openapi.json"):
        target_instance = get_healthy_catalog_candidates()[0]
        return await forward_request(request, target_instance, f"/api/catalog/{path}")

    try:
        user_headers = validate_jwt_and_extract_headers(request)
    except ValueError as err:
        logger.error(f"JWT validation failed for catalog: {err}")
        return JSONResponse(status_code=401, content={"detail": str(err)})

    candidates = get_healthy_catalog_candidates()
    last_response = None
    for idx, instance_url in enumerate(candidates):
        res = await forward_request(request, instance_url, f"/api/catalog/{path}", extra_headers=user_headers)
        if res.status_code != 502:
            return res
        CATALOG_UNHEALTHY_UNTIL[instance_url] = time.time() + 10.0
        last_response = res
        if idx < len(candidates) - 1:
            logger.warning(f"Instance {instance_url} unavailable, switching to backup...")

    return last_response


@app.api_route("/orders{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy_orders(path: str, request: Request):
    if path in ("/docs", "/openapi.json"):
        return await forward_request(request, ORDER_SERVICE_URL, f"/orders{path}")

    try:
        user_headers = validate_jwt_and_extract_headers(request)
    except ValueError as err:
        logger.error(f"JWT validation failed for orders: {err}")
        return JSONResponse(status_code=401, content={"detail": str(err)})

    return await forward_request(request, ORDER_SERVICE_URL, f"/orders{path}", extra_headers=user_headers)


@app.api_route("/graphql", methods=["GET", "POST", "OPTIONS"])
async def proxy_graphql(request: Request):
    return await forward_request(request, GRAPHQL_GATEWAY_URL, "/graphql")

@app.get("/api/inventory/docs")
@app.get("/api/inventory/openapi.json")
async def proxy_inventory_docs(request: Request):
    return await forward_request(request, INVENTORY_SERVICE_URL, request.url.path)

@app.get("/api/reviews/docs")
@app.get("/api/reviews/openapi.json")
async def proxy_reviews_docs(request: Request):
    return await forward_request(request, REVIEW_SERVICE_URL, request.url.path)

@app.api_route("/api/inventory{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy_inventory(path: str, request: Request):
    try:
        user_headers = validate_jwt_and_extract_headers(request)
    except ValueError as err:
        return JSONResponse(status_code=401, content={"detail": str(err)})
    return await forward_request(request, INVENTORY_SERVICE_URL, f"/api/inventory{path}", extra_headers=user_headers)

@app.api_route("/api/reviews{path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
async def proxy_reviews(path: str, request: Request):
    try:
        user_headers = validate_jwt_and_extract_headers(request)
    except ValueError as err:
        return JSONResponse(status_code=401, content={"detail": str(err)})
    return await forward_request(request, REVIEW_SERVICE_URL, f"/api/reviews{path}", extra_headers=user_headers)