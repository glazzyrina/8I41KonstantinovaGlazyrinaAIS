import os
import uuid
import asyncio
import socket
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import List, Optional
import httpx
from fastapi import FastAPI, HTTPException, Header, Depends, status
from pydantic import BaseModel, Field

from observability import init_fastapi_observability

INSTANCE_NAME = os.getenv("INSTANCE_NAME", "review-service-1")
PORT = int(os.getenv("PORT", "8000"))
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")


class ReviewItem(BaseModel):
    review_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    product_id: int
    user_id: str
    rating: int = Field(..., ge=1, le=5)
    comment: str
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


reviews_db: List[ReviewItem] = [
    ReviewItem(product_id=1, user_id="seed-user-1", rating=5, comment="Отличный ноутбук для работы и разработки!"),
    ReviewItem(product_id=2, user_id="seed-user-2", rating=4, comment="Хороший смартфон, быстрая зарядка."),
]


async def register_in_consul():
    container_ip = socket.gethostbyname(socket.gethostname())
    payload = {
        "ID": INSTANCE_NAME,
        "Name": "review-service",
        "Address": container_ip,
        "Port": PORT,
        "Check": {
            "HTTP": f"http://{container_ip}:{PORT}/health",
            "Interval": "10s",
            "DeregisterCriticalServiceAfter": "60s",
        },
    }
    for _ in range(5):
        try:
            async with httpx.AsyncClient() as client:
                await client.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload, timeout=3.0)
            return
        except Exception:
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await register_in_consul()
    yield


app = FastAPI(
    title="Review Service (Отзывы и рейтинги техники)",
    lifespan=lifespan,
    docs_url="/api/reviews/docs",
    openapi_url="/api/reviews/openapi.json"
)

logger, tracer = init_fastapi_observability(app, "review")


class CreateReviewRequest(BaseModel):
    product_id: int
    rating: int = Field(..., ge=1, le=5)
    comment: str = Field(..., min_length=2, max_length=500)


def require_user(
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
    x_user_id: Optional[str] = Header(None, alias="X-User-Id"),
):
    if x_user_role not in ("user", "admin") or not x_user_id:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Требуется авторизация пользователя")
    return x_user_id


@app.get("/health")
async def health():
    return {"status": "healthy", "service": INSTANCE_NAME}


@app.get("/api/reviews/product/{product_id}")
async def get_product_reviews(product_id: int):
    product_reviews = [r for r in reviews_db if r.product_id == product_id]
    avg_rating = round(sum(r.rating for r in product_reviews) / len(product_reviews), 2) if product_reviews else 0.0
    return {
        "product_id": product_id,
        "reviews_count": len(product_reviews),
        "average_rating": avg_rating,
        "reviews": product_reviews,
    }


@app.post("/api/reviews", status_code=status.HTTP_201_CREATED)
async def create_review(req: CreateReviewRequest, user_id: str = Depends(require_user)):
    new_review = ReviewItem(
        product_id=req.product_id,
        user_id=user_id,
        rating=req.rating,
        comment=req.comment,
    )
    reviews_db.append(new_review)
    logger.info(f"New review created for product_id={req.product_id} by user={user_id}, rating={req.rating}")
    return new_review