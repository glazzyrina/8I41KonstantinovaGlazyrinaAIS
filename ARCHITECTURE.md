# Архитектура системы «Маркетплейс техники»

## 1. Архитектурная схема (C4 Container Diagram)

```mermaid
flowchart LR
    Client[Клиент / Swagger / k6] --> Nginx[Nginx :8080]
    Nginx --> Gateway[API Gateway :8085]
    Nginx --> GraphQL[GraphQL Gateway :8000]

    Gateway -->|HTTP + JWT| Auth[Auth Service :8000]
    Gateway -->|HTTP + Circuit Breaker| Catalog1[Catalog-1 :8000]
    Gateway -->|HTTP + Circuit Breaker| Catalog2[Catalog-2 :8000]
    Gateway -->|HTTP| Order[Order Service :8081]
    Gateway -->|HTTP| Inventory[Inventory Service :8000]
    Gateway -->|HTTP| Review[Review Service :8000]
    Gateway -->|GraphQL| GraphQL

    GraphQL -.->|HTTP| Catalog1
    GraphQL -.->|HTTP| Inventory
    GraphQL -.->|HTTP| Review
    GraphQL -.->|HTTP| Order

    Order -->|gRPC :50051| Payment[Payment Service :8001]
    Order -->|AMQP| RabbitMQ[(RabbitMQ :5672)]
    RabbitMQ -->|Consume| Notification[Notification Service :8000]

    Order -->|orders-events| Kafka[(Apache Kafka :29092)]
    Kafka -->|Consume| Inventory
    Kafka -->|Consume| Analytics[Analytics Service :8006]

    Auth -.->|Register| Consul[(Consul :8500)]
    Catalog1 -.->|Register| Consul
    Catalog2 -.->|Register| Consul
    Inventory -.->|Register| Consul
    Review -.->|Register| Consul

    Promtail[Promtail] -->|Logs| Loki[(Loki :3100)]
    Prometheus[(Prometheus :9090)] -->|Scrape /metrics| BusinessGroup[Все 10 микросервисов]
    Grafana[Grafana :3000] --> Prometheus
    Grafana --> Loki
    Grafana --> Jaeger[(Jaeger :16686)]
```

---

## 2. Описание 10 микросервисов

| № | Сервис | Контейнер(ы) | Порт | Зона ответственности | Технологии |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1** | **API Gateway** | `api-gateway` | `8085` (`8000`) | Единая точка входа, валидация JWT (`HS256`), RBAC-заголовки, Rate Limiting, Retry, Circuit Breaker и пул соединений | Python, FastAPI, HTTPX, PyJWT |
| **2** | **Auth Service** | `auth` | `8000` | Регистрация и аутентификация пользователей, хеширование паролей (`bcrypt`), выпуск JWT-токенов | Python, FastAPI, Passlib, PyJWT |
| **3** | **Catalog Service** | `catalog-1`, `catalog-2` | `8000` | CRUD-операции с каталогом техники с пагинацией и RBAC (запущен в 2 репликах для отказоустойчивости) | Python, FastAPI, Pydantic |
| **4** | **Order Service** | `order-service` | `8081` (`8000`) | Управление заказами по паттернам CQRS и Event Sourcing, координация оплаты по gRPC и публикация событий | Python, FastAPI, AIOKafka, gRPC, Pika |
| **5** | **Payment Service** | `payment-service` | `8001` (metrics), `50051` (gRPC) | Синхронная проверка и проведение платежей по протоколу gRPC, имитация сбоев шлюза | Python, gRPC, Protobuf, Prometheus Client |
| **6** | **Inventory Service** | `inventory-service` | `8000` | Учёт складских остатков техники, автоматическое резервирование (`OrderCreated`) и компенсация (`OrderCancelled`) | Python, FastAPI, AIOKafka, HTTPX |
| **7** | **Review Service** | `review-service` | `8000` | Публикация отзывов покупателей (1–5 звёзд) и динамический расчёт среднего рейтинга техники | Python, FastAPI, Pydantic, HTTPX |
| **8** | **Notification Service** | `notification-service` | `8000` | Асинхронная отправка уведомлений покупателям об оплате или отмене заказа из очередей RabbitMQ | Python, FastAPI, Pika (RabbitMQ) |
| **9** | **Analytics Service** | `analytics_service` | `8006` (`8000`) | Построение Read-проекции аналитики (выручка, средний чек, статистика статусов) из событий Kafka | Python, FastAPI, AIOKafka |
| **10** | **GraphQL Gateway** | `graphql-gateway` | `8000` | Агрегация данных из Catalog, Inventory, Review и Order сервисов (API Composition + DataLoader) | Python, FastAPI, Strawberry GraphQL |

---

## 3. Инфраструктура и ключевые паттерны

* **Входная балансировка и шлюз:** `Nginx` (`:8080`) распределяет внешний трафик на `API Gateway` (`:8085`) и `GraphQL Gateway`.
* **Отказоустойчивость (Circuit Breaker & Retry):** `API Gateway` использует пул постоянных HTTP-соединений, автоматически повторяет запрос на резервный инстанс каталога при сбое и временно исключает недоступный узел из ротации.
* **Хореографическая Saga (Kafka + RabbitMQ):** при создании заказа `Inventory Service` резервирует технику на складе по событию `OrderCreated` из топика `orders-events`, а при отмене (`OrderCancelled`) выполняет компенсирующий возврат остатков.
* **Сквозная наблюдаемость (Observability):** все сервисы подключены к модулю `observability.py`, обеспечивающему передачу контекста трассировки W3C `traceparent` в `Jaeger`, экспорт метрик в `Prometheus` и сбор JSON-логов через `Promtail` в `Loki`.