import os
from typing import Optional
from fastapi import FastAPI, HTTPException, Query, Header, Depends
from fastapi.security import HTTPBearer
from pydantic import BaseModel, Field
import httpx

from observability import init_fastapi_observability

swagger_bearer = HTTPBearer(auto_error=False)

app = FastAPI(
    title="Catalog Service",
    version="4.0.0",
    description="Микросервис каталога товаров с RBAC-авторизацией по заголовкам от API Gateway",
    docs_url="/api/catalog/docs",
    openapi_url="/api/catalog/openapi.json",
    dependencies=[Depends(swagger_bearer)]
)

INSTANCE_NAME = os.getenv("INSTANCE_NAME", "catalog-default")
PORT = int(os.getenv("PORT", "8000"))
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500/v1/agent/service/register")
CONSUL_DEREGISTER_URL = f"http://consul:8500/v1/agent/service/deregister/{INSTANCE_NAME}"

logger, tracer = init_fastapi_observability(app, "catalog")

products_db = {
    1: {"id": 1, "name": "Laptop", "price": 75000},
    2: {"id": 2, "name": "Wireless mouse", "price": 2500},
    3: {"id": 3, "name": "Keyboard", "price": 4500},
    4: {"id": 4, "name": "Gaming Monitor", "price": 32000},
    5: {"id": 5, "name": "USB-C Hub", "price": 1800}
}
id_counter = 6


class Product(BaseModel):
    name: str = Field(..., example="Mechanical Keyboard")
    price: float = Field(..., example=5500.0)


def require_authenticated(x_user_role: Optional[str] = Header(None, alias="X-User-Role")):
    if x_user_role not in ("user", "admin"):
        logger.error("Unauthorized catalog access attempt")
        raise HTTPException(status_code=403, detail="Forbidden: требуется валидная роль пользователя (user или admin)")
    return x_user_role


def require_admin(x_user_role: Optional[str] = Header(None, alias="X-User-Role")):
    if x_user_role != "admin":
        logger.error("Forbidden admin action attempt in catalog")
        raise HTTPException(status_code=403, detail="Forbidden: доступ разрешен только для роли admin")
    return x_user_role


@app.on_event("startup")
async def startup_event():
    payload = {"Name": "catalog-service", "ID": INSTANCE_NAME, "Address": INSTANCE_NAME, "Port": PORT}
    try:
        async with httpx.AsyncClient() as client:
            await client.put(CONSUL_URL, json=payload, timeout=5.0)
    except Exception:
        pass


@app.on_event("shutdown")
async def shutdown_event():
    try:
        async with httpx.AsyncClient() as client:
            await client.put(CONSUL_DEREGISTER_URL, timeout=5.0)
    except Exception:
        pass


@app.get("/api/catalog/products")
async def get_products(
    page: int = Query(1, ge=1),
    limit: int = Query(10, ge=1, le=100),
    role: str = Depends(require_authenticated)
):
    logger.info(f"[{INSTANCE_NAME}] Fetching products page={page}, limit={limit}")
    all_products = list(products_db.values())
    start = (page - 1) * limit
    end = start + limit
    return {
        "instance_id": INSTANCE_NAME,
        "page": page,
        "limit": limit,
        "total_items": len(all_products),
        "products": all_products[start:end]
    }


@app.get("/api/catalog/products/{id}")
async def get_product_by_id(id: int, role: str = Depends(require_authenticated)):
    if id not in products_db:
        logger.error(f"[{INSTANCE_NAME}] Product id={id} not found")
        raise HTTPException(status_code=404, detail="Product not found")
    logger.info(f"[{INSTANCE_NAME}] Returned product id={id}")
    return products_db[id]


@app.post("/api/catalog/products")
async def create_product(product: Product, role: str = Depends(require_admin)):
    global id_counter
    new_product = {"id": id_counter, "name": product.name, "price": product.price}
    products_db[id_counter] = new_product
    id_counter += 1
    logger.info(f"[{INSTANCE_NAME}] Created product id={new_product['id']}")
    return new_product


@app.put("/api/catalog/products/{id}")
async def update_product(id: int, updated_product: Product, role: str = Depends(require_admin)):
    if id not in products_db:
        logger.error(f"[{INSTANCE_NAME}] Update failed: product id={id} not found")
        raise HTTPException(status_code=404, detail="Product not found")
    products_db[id].update({"name": updated_product.name, "price": updated_product.price})
    logger.info(f"[{INSTANCE_NAME}] Updated product id={id}")
    return products_db[id]


@app.delete("/api/catalog/products/{id}")
async def delete_product(id: int, role: str = Depends(require_admin)):
    if id not in products_db:
        logger.error(f"[{INSTANCE_NAME}] Delete failed: product id={id} not found")
        raise HTTPException(status_code=404, detail="Product not found")
    deleted_product = products_db.pop(id)
    logger.info(f"[{INSTANCE_NAME}] Deleted product id={id}")
    return {"message": "Product deleted successfully", "product": deleted_product}
