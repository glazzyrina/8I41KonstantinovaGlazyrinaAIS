# Архитектура системы

## Архитектурная схема

```mermaid
graph LR
    Client[Клиент / Swagger / k6] --> Nginx[Nginx :8080]
    Nginx --> Gateway[API Gateway :8085]

    Gateway -->|HTTP + JWT| Auth[Auth Service :8000]
    Gateway -->|HTTP Round-Robin| Catalog1[Catalog-1 :8000]
    Gateway -->|HTTP Round-Robin| Catalog2[Catalog-2 :8000]
    Gateway -->|HTTP| Order[Order Service :8000]
    Gateway -->|GraphQL| GraphQL[GraphQL Gateway :8000]

    Order -->|gRPC :50051| Payment[Payment Service :8001]
    Order -->|AMQP| RabbitMQ[(RabbitMQ :5672)]
    RabbitMQ --> Notification[Notification Service :8000]

    Order -->|events| Kafka[(Kafka :29092)]
    Kafka --> Analytics[Analytics Service :8000]

    Auth -.->|register| Consul[(Consul :8500)]
    Catalog1 -.->|register| Consul
    Catalog2 -.->|register| Consul

    Promtail[Promtail] -->|logs| Loki[(Loki :3100)]
    Prometheus[(Prometheus :9090)] -->|scrape /metrics| Gateway
    Prometheus -->|scrape /metrics| Order
    Prometheus -->|scrape /metrics| Payment
    Grafana[Grafana :3000] --> Prometheus
    Grafana --> Loki
    Grafana --> Jaeger[(Jaeger :16686)]
```

---

## Описание сервисов

| Сервис | Зона ответственности | Порт | Технологии |
| :--- | :--- | :--- | :--- |
| **Nginx** | Входной reverse-proxy и балансировка внешнего трафика | `8080` (внутр. `80`) | Nginx Alpine |
| **API Gateway** | Единая точка входа, валидация JWT, RBAC-заголовки, Rate Limiting, балансировка на реплики Catalog | `8085` (внутр. `8000`) | Python, FastAPI, HTTPX, PyJWT |
| **Auth Service** | Регистрация и аутентификация пользователей, хеширование паролей, выпуск JWT-токенов | `8000` | Python, FastAPI, Passlib (bcrypt), PyJWT |
| **Catalog Service** | CRUD-операции с каталогом товаров (запущен в 2 репликах `catalog-1` и `catalog-2` для отказоустойчивости) | `8000` | Python, FastAPI, Pydantic |
| **Order Service** | Управление заказами (CQRS + Event Sourcing), координация оплаты по gRPC и публикация событий | `8081` (внутр. `8000`) | Python, FastAPI, AIOKafka, gRPC, Pika |
| **Payment Service** | Проверка и проведение платежей по gRPC, отдача метрик Prometheus | `8001` (metrics), `50051` (gRPC) | Python, gRPC, Protobuf, Prometheus Client |
| **Notification Service** | Асинхронная отправка уведомлений клиентам об оплате или отмене заказа | `8000` | Python, FastAPI, Pika (RabbitMQ) |
| **Analytics Service** | Построение Read-модели аналитики (выручка, средний чек, статистика статусов) по событиям из Kafka | `8006` (внутр. `8000`) | Python, FastAPI, AIOKafka |
| **GraphQL Gateway** | Агрегация данных каталога и заказов в едином GraphQL API | `8000` | Python, FastAPI, GraphQL |
| **Consul** | Service Discovery — реестр микросервисов и контроль их доступности | `8500` | HashiCorp Consul |
| **Kafka & Zookeeper** | Распределённый брокер событий для Event Sourcing и асинхронной аналитики | `9092`, `8088` (Kafka UI) | Confluent Kafka, Zookeeper |
| **RabbitMQ** | Брокер очередей сообщений для гарантированной доставки уведомлений | `5672`, `15672` (UI) | RabbitMQ 3 Management |
| **Observability Stack** | Сбор метрик, централизованное JSON-логирование, распределённая трассировка и визуализация | `9090`, `3000`, `16686`, `3100` | Prometheus, Grafana, Jaeger, Loki, Promtail |

---

## Отказоустойчивость и надёжность

* **Горизонтальное масштабирование:** Сервис каталога работает в двух экземплярах (`catalog-1`, `catalog-2`) с балансировкой запросов на уровне `API Gateway`. При отказе одного из инстансов система продолжает обрабатывать запросы без потери доступности.
* **Контроль порядка запуска:** В `docker-compose.yml` настроены проверки состояния (`healthcheck`) для `consul`, `rabbitmq`, `zookeeper` и `kafka`, а зависимые сервисы запускаются строго после их готовности (`condition: service_healthy`).
* **Сквозная трассировка:** Все микросервисы используют единый модуль `observability.py` с передачей контекста W3C `traceparent` через HTTP, gRPC и RabbitMQ.
