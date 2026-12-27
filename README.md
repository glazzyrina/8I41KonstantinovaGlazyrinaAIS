# Микросервисный маркетплейс техники

Распределённая микросервисная платформа для поиска, резервирования и покупки компьютерной и цифровой техники, а также публикации отзывов. Система объединяет **10 микросервисов** (в 11 контейнерах), балансировщик Nginx, Service Discovery (Consul), брокеры сообщений (Apache Kafka, RabbitMQ) и полный стек наблюдаемости (Prometheus, Grafana, Jaeger, Loki, Promtail).

---

## 1. Инструкция по запуску

1. Клонируйте репозиторий и перейдите в директорию проекта:
   ```bash
   git clone https://github.com
   cd 8I41KonstantinovaGlazyrinaAIS
   ```

2. Убедитесь, что в корне проекта присутствует файл `.env` со следующими переменными окружения:
   ```env
   JWT_SECRET=super-secret-jwt-key-from-env-2026
   RABBITMQ_DEFAULT_USER=guest
   RABBITMQ_DEFAULT_PASS=guest
   GF_SECURITY_ADMIN_USER=admin
   GF_SECURITY_ADMIN_PASSWORD=admin
   GENERAL_LIMIT=100000
   LOGIN_LIMIT=100000
   ```

3. Запустите всю инфраструктуру и 10 микросервисов одной командой:
   ```bash
   docker-compose up --build -d
   ```

4. Проверьте статус контейнеров (инфраструктурные узлы должны иметь статус `healthy`):
   ```bash
   docker-compose ps
   ```

---

## 2. Описание API и веб-интерфейсов

### Документация Swagger / OpenAPI и GraphQL
* **API Gateway (Swagger UI):** `http://localhost:8085/docs`
* **Auth Service (Swagger через Gateway):** `http://localhost:8085/auth/docs`
* **Catalog Service (Swagger через Gateway):** `http://localhost:8085/api/catalog/docs`
* **Inventory Service (Swagger через Gateway):** `http://localhost:8085/api/inventory/docs`
* **Review Service (Swagger через Gateway):** `http://localhost:8085/api/reviews/docs`
* **Order Service (Swagger прямой):** `http://localhost:8081/docs`
* **GraphQL Playground (через Nginx / Gateway):** `http://localhost:8080/graphql` и `http://localhost:8085/graphql`

### Ключевые эндпоинты (через API Gateway `http://localhost:8085`)

| Метод | Эндпоинт | Доступ | Описание |
| :--- | :--- | :--- | :--- |
| `POST` | `/auth/register` | Публичный | Регистрация нового пользователя (`email`, `password`, `role`) |
| `POST` | `/auth/login` | Публичный | Аутентификация и получение JWT-токена (`HS256`) |
| `GET` | `/auth/me` | JWT (`user`, `admin`) | Получение информации о текущем пользователе |
| `GET` | `/api/catalog/products` | JWT (`user`, `admin`) | Получение списка техники с пагинацией |
| `POST` | `/api/catalog/products` | JWT (`admin`) | Добавление новой позиции техники в каталог |
| `GET` | `/api/inventory/{product_id}` | JWT (`user`, `admin`) | Проверка доступных и зарезервированных остатков на складе |
| `POST` | `/api/inventory/restock` | JWT (`admin`) | Пополнение остатков техники на складе |
| `GET` | `/api/reviews/product/{product_id}` | JWT (`user`, `admin`) | Получение списка отзывов и среднего рейтинга товара |
| `POST` | `/api/reviews` | JWT (`user`, `admin`) | Публикация отзыва и оценки (1–5 звёзд) на товар |
| `POST` | `/orders` | JWT (`user`, `admin`) | Создание нового заказа (Event Sourcing + Saga в Kafka) |
| `POST` | `/orders/{order_id}/pay` | JWT (`user`, `admin`) | Оплата заказа (gRPC вызов Payment Service + RabbitMQ) |
| `POST` | `/orders/{order_id}/cancel` | JWT (`user`, `admin`) | Отмена заказа с возвратом резерва на склад |
| `GET` | `/orders/{order_id}` | JWT (`user`, `admin`) | Получение актуального состояния заказа из Read Model |
| `POST` | `/graphql` | Публичный | Агрегированные запросы (`productDetails`, `orderById`) |
| `GET` | `http://localhost:8006/analytics/summary` | Публичный | Сводная аналитика по заказам, выручке и среднему чеку |

### Инструменты мониторинга и инфраструктуры
* **Grafana (дашборды и логи):** `http://localhost:3000` (`admin` / `admin`)
* **Jaeger UI (трассировка):** `http://localhost:16686`
* **Prometheus (метрики):** `http://localhost:9090`
* **Consul UI (Service Discovery):** `http://localhost:8500`
* **RabbitMQ Management:** `http://localhost:15672` (`guest` / `guest`)
* **Kafka UI:** `http://localhost:8088`

---

## 3. Тестирование

### Автоматический End-to-End (E2E) тест
Скрипт `e2e_test.py` выполняет сквозной 9-шаговый сценарий по всем микросервисам: регистрация → получение JWT → просмотр каталога → проверка остатков склада → создание заказа → оплата по gRPC → проверка статуса `PAID` и списания резерва на складе → публикация отзыва → проверка обновления аналитики:
```bash
python e2e_test.py
```

### Нагрузочное тестирование (k6)
Сценарий `load_test.js` моделирует 2-минутный тест с ростом нагрузки до 60 виртуальных пользователей (логин → просмотр каталога → создание заказа):
```bash
docker run --rm -i --network 8i41konstantinovaglazyrinaais_main_network -v "${PWD}:/scripts" grafana/k6 run /scripts/load_test.js
```

### Результаты нагрузочного тестирования и выводы

#### Графики метрик в Grafana и итоговый отчёт k6:
![Графики нагрузки в Grafana](images/grafana_load_test.jpg)
![Итоговая таблица k6](images/k6_summary.jpg)

* **Общее количество запросов:** `9844` за 2 минуты (`3281` полная итерация)
* **Средний RPS:** `81.57 req/s` (пиковый RPS на API Gateway — `~105 req/s`)
* **Доля ошибок (Error Rate):** `0.00%` (0 ошибок из 9844 запросов)
* **Задержки (Latency):** медиана (`p50`) = `193.05 ms`, `p90` = `436.16 ms`, `p95` = `524.25 ms` (порог `< 1000 ms` выполнен)
* **Отказоустойчивость:** при остановке одного инстанса каталога (`docker stop catalog-1`) система продолжает обслуживать запросы через `catalog-2` с `0.00%` ошибок (`86.03 req/s`, `p95 = 504.69 ms`) благодаря пулу соединений `httpx.AsyncClient`, автоматическому Retry и Circuit Breaker в `API Gateway`.
* **Вывод и узкие места:** Система стабильно выдерживает пиковую нагрузку в 60 одновременных пользователей без отказов. Основная доля времени отклика (`~480–520 ms` на пике) приходится на сервис `auth` из-за криптографической проверки паролей алгоритмом `bcrypt` при каждом входе, тогда как `catalog` и `order` обрабатывают запросы быстрее `30 ms`.
