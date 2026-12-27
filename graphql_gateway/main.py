import os
from typing import List, Optional
import strawberry
from strawberry.fastapi import GraphQLRouter
from strawberry.dataloader import DataLoader
from fastapi import FastAPI
import httpx

CATALOG_URL = "http://catalog-1:8000"
INVENTORY_URL = "http://inventory-service:8000"
REVIEW_URL = "http://review-service:8000"
ORDER_URL = "http://order-service:8000"

INTERNAL_HEADERS = {"X-User-Role": "user", "X-User-Id": "graphql-gateway"}


@strawberry.type(description="Информация о товаре из Catalog Service")
class ProductType:
    id: strawberry.ID
    name: str
    price: float


@strawberry.type(description="Складские остатки из Inventory Service")
class InventoryType:
    product_id: int
    available_qty: int
    reserved_qty: int


@strawberry.type(description="Отзыв покупателя из Review Service")
class ReviewType:
    review_id: str
    user_id: str
    rating: int
    comment: str
    created_at: str


@strawberry.type(description="Агрегированная карточка товара (Catalog + Inventory + Reviews)")
class ProductFullCardType:
    id: strawberry.ID
    name: str
    price: float
    available_qty: int
    reserved_qty: int
    average_rating: float
    reviews_count: int
    reviews: List[ReviewType]


async def load_products_by_ids(keys: List[int]) -> List[ProductType]:
    """Пакетный загрузчик (DataLoader) для предотвращения проблемы N+1."""
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(
                f"{CATALOG_URL}/api/catalog/products?limit=100",
                headers=INTERNAL_HEADERS,
                timeout=3.0
            )
            catalog_data = response.json()
            products_map = {int(p["id"]): p for p in catalog_data.get("products", [])}
        except Exception:
            products_map = {}

        result = []
        for product_id in keys:
            search_key = int(product_id)
            if search_key in products_map:
                p = products_map[search_key]
                result.append(ProductType(id=strawberry.ID(str(p["id"])), name=p["name"], price=p["price"]))
            else:
                result.append(ProductType(id=strawberry.ID(str(product_id)), name=f"Product {product_id} not found", price=0.0))
        return result


product_loader = DataLoader(load_fn=load_products_by_ids)


@strawberry.type(description="Позиция заказа")
class OrderItemType:
    qty: int
    product_id: strawberry.Private[int]

    @strawberry.field(description="Загрузка товара через DataLoader (решение N+1)")
    async def product(self) -> ProductType:
        return await product_loader.load(self.product_id)


@strawberry.type(description="Агрегированный заказ пользователя из Order Service")
class OrderType:
    order_id: strawberry.ID
    status: str
    total_amount: float
    updated_at: str
    items: List[OrderItemType]


@strawberry.type
class Query:
    @strawberry.field(description="Агрегированная карточка товара: каталог + остатки на складе + отзывы и рейтинг")
    async def productDetails(self, productId: int) -> Optional[ProductFullCardType]:
        async with httpx.AsyncClient() as client:
            cat_res = await client.get(
                f"{CATALOG_URL}/api/catalog/products/{productId}",
                headers=INTERNAL_HEADERS,
                timeout=3.0
            )
            if cat_res.status_code != 200:
                return None
            cat_data = cat_res.json()

            # Запрос остатков из Inventory Service
            available_qty, reserved_qty = 0, 0
            try:
                inv_res = await client.get(f"{INVENTORY_URL}/api/inventory/{productId}", timeout=3.0)
                if inv_res.status_code == 200:
                    inv_data = inv_res.json()
                    available_qty = inv_data.get("available_qty", 0)
                    reserved_qty = inv_data.get("reserved_qty", 0)
            except Exception:
                pass

            # Запрос отзывов и рейтинга из Review Service
            avg_rating, reviews_count, reviews_list = 0.0, 0, []
            try:
                rev_res = await client.get(f"{REVIEW_URL}/api/reviews/product/{productId}", timeout=3.0)
                if rev_res.status_code == 200:
                    rev_data = rev_res.json()
                    avg_rating = rev_data.get("average_rating", 0.0)
                    reviews_count = rev_data.get("reviews_count", 0)
                    reviews_list = [
                        ReviewType(
                            review_id=r["review_id"],
                            user_id=r["user_id"],
                            rating=r["rating"],
                            comment=r["comment"],
                            created_at=r["created_at"]
                        )
                        for r in rev_data.get("reviews", [])
                    ]
            except Exception:
                pass

            return ProductFullCardType(
                id=strawberry.ID(str(cat_data["id"])),
                name=cat_data["name"],
                price=cat_data["price"],
                available_qty=available_qty,
                reserved_qty=reserved_qty,
                average_rating=avg_rating,
                reviews_count=reviews_count,
                reviews=reviews_list
            )

    @strawberry.field(description="Получить детали заказа по orderId с подгрузкой товаров через DataLoader")
    async def orderById(self, orderId: strawberry.ID) -> Optional[OrderType]:
        async with httpx.AsyncClient() as client:
            try:
                res = await client.get(
                    f"{ORDER_URL}/orders/{orderId}",
                    headers=INTERNAL_HEADERS,
                    timeout=3.0
                )
                if res.status_code != 200:
                    return None
                data = res.json()
            except Exception:
                return None

            items = [
                OrderItemType(qty=item.get("qty", 1), product_id=int(item["product_id"]))
                for item in data.get("items", [])
            ]
            return OrderType(
                order_id=strawberry.ID(data["order_id"]),
                status=data["status"],
                total_amount=data["total_amount"],
                updated_at=data["updated_at"],
                items=items
            )


schema = strawberry.Schema(query=Query)
graphql_app = GraphQLRouter(schema)

app = FastAPI(
    title="GraphQL Gateway",
    version="4.0.0",
    description="Шлюз агрегации данных (API Composition) из Catalog, Inventory, Review и Order сервисов"
)
app.include_router(graphql_app, prefix="/graphql")
