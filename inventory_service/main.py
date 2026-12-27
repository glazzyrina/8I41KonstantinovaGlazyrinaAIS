import os
import json
import asyncio
import socket
from contextlib import asynccontextmanager
from typing import Dict, List, Optional
import httpx
from fastapi import FastAPI, HTTPException, Header, Depends, status
from pydantic import BaseModel, Field
from aiokafka import AIOKafkaConsumer

from observability import init_fastapi_observability

INSTANCE_NAME = os.getenv("INSTANCE_NAME", "inventory-service-1")
PORT = int(os.getenv("PORT", "8000"))
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "orders-events"

# Начальные остатки техники на складе
inventory_stock: Dict[int, Dict] = {
    1: {"product_id": 1, "name": "Laptop", "available_qty": 1000, "reserved_qty": 0},
    2: {"product_id": 2, "name": "Smartphone", "available_qty": 40, "reserved_qty": 0},
    3: {"product_id": 3, "name": "Headphones", "available_qty": 60, "reserved_qty": 0},
    4: {"product_id": 4, "name": "Monitor", "available_qty": 15, "reserved_qty": 0},
    5: {"product_id": 5, "name": "Keyboard", "available_qty": 50, "reserved_qty": 0},
}
order_reservations: Dict[str, List[Dict]] = {}


async def register_in_consul():
    container_ip = socket.gethostbyname(socket.gethostname())
    payload = {
        "ID": INSTANCE_NAME,
        "Name": "inventory-service",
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


async def kafka_inventory_worker():
    consumer = None
    while True:
        try:
            consumer = AIOKafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id="inventory-service-saga-group",
                auto_offset_reset="latest",
            )
            await consumer.start()
            break
        except Exception:
            if consumer:
                await consumer.stop()
            await asyncio.sleep(5)

    try:
        async for message in consumer:
            event_data = json.loads(message.value.decode("utf-8"))
            order_id = event_data.get("order_id")
            event_type = event_data.get("event_type")
            payload = event_data.get("payload", {})

            if event_type == "OrderCreated" and order_id not in order_reservations:
                items = payload.get("items", [])
                reserved_items = []
                for item in items:
                    pid = int(item.get("product_id", 0))
                    qty = int(item.get("qty", 1))
                    if pid in inventory_stock and inventory_stock[pid]["available_qty"] >= qty:
                        inventory_stock[pid]["available_qty"] -= qty
                        inventory_stock[pid]["reserved_qty"] += qty
                        reserved_items.append({"product_id": pid, "qty": qty})
                order_reservations[order_id] = reserved_items
                logger.info(f"Inventory reserved for order {order_id}: {reserved_items}")

            elif event_type == "OrderCancelled" and order_id in order_reservations:
                for item in order_reservations.pop(order_id):
                    pid = item["product_id"]
                    qty = item["qty"]
                    if pid in inventory_stock:
                        inventory_stock[pid]["available_qty"] += qty
                        inventory_stock[pid]["reserved_qty"] = max(0, inventory_stock[pid]["reserved_qty"] - qty)
                logger.info(f"Inventory reservation released (compensated) for cancelled order {order_id}")
    except asyncio.CancelledError:
        pass
    finally:
        if consumer:
            await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await register_in_consul()
    worker_task = asyncio.create_task(kafka_inventory_worker())
    yield
    worker_task.cancel()


app = FastAPI(
    title="Inventory Service (Склад и резервирование техники)",
    lifespan=lifespan,
    docs_url="/api/inventory/docs",
    openapi_url="/api/inventory/openapi.json"
)

logger, tracer = init_fastapi_observability(app, "inventory")


class RestockRequest(BaseModel):
    product_id: int
    add_qty: int = Field(..., gt=0)


def require_admin(x_user_role: Optional[str] = Header(None, alias="X-User-Role")):
    if x_user_role != "admin":
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Требуются права администратора")


@app.get("/health")
async def health():
    return {"status": "healthy", "service": INSTANCE_NAME}


@app.get("/api/inventory")
async def get_all_inventory():
    return {"items": list(inventory_stock.values())}


@app.get("/api/inventory/{product_id}")
async def get_product_inventory(product_id: int):
    if product_id not in inventory_stock:
        raise HTTPException(status_code=404, detail="Товар не найден на складе")
    return inventory_stock[product_id]


@app.post("/api/inventory/restock")
async def restock_product(req: RestockRequest, _=Depends(require_admin)):
    if req.product_id not in inventory_stock:
        inventory_stock[req.product_id] = {
            "product_id": req.product_id,
            "name": f"Tech Item #{req.product_id}",
            "available_qty": 0,
            "reserved_qty": 0,
        }
    inventory_stock[req.product_id]["available_qty"] += req.add_qty
    logger.info(f"Restocked product_id={req.product_id} by +{req.add_qty}")
    return inventory_stock[req.product_id]
