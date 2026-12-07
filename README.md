# Микросервисная платформа интернет-магазина

Распределённая микросервисная система, объединяющая бизнес-сервисы (Auth, Catalog, Order, Payment, Notification, Analytics), API Gateway, балансировщик Nginx, Service Discovery (Consul), брокеры сообщений (Kafka, RabbitMQ) и полный стек наблюдаемости (Prometheus, Grafana, Jaeger, Loki, Promtail).

---

## 1. Инструкция по запуску

1. Клонируйте репозиторий и перейдите в папку проекта:
   ```bash
   git clone https://github.com
   cd 8I41KonstantinovaGlazyrinaAIS
   ```

2. Убедитесь, что в корне проекта создан файл `.env` с переменными окружения:
   ```env
   JWT_SECRET=super-secret-jwt-key-from-env-2026
   RABBITMQ_DEFAULT_USER=guest
   RABBITMQ_DEFAULT_PASS=guest
   GF_SECURITY_ADMIN_USER=admin
   GF_SECURITY_ADMIN_PASSWORD=admin
   GENERAL_LIMIT=100000
   LOGIN_LIMIT=100000
   ```

3. Запустите всю инфраструктуру и микросервисы одной командой:
   ```bash
   docker-compose up --build -d
   ```

4. Проверьте статус контейнеров (инфраструктурные сервисы должны иметь статус `healthy`):
   ```bash
   docker-compose ps
   ```

---

## Описание API и веб-интерфейсов

### Документация Swagger / OpenAPI
* **API Gateway (единая точка входа):** `http://localhost:8085/docs`
* **Order Service (прямой доступ):** `http://localhost:8081/docs`

### Ключевые эндпоинты (через API Gateway `http://localhost:8085`)

| Метод | Эндпоинт | Доступ | Описание |
| :--- | :--- | :--- | :--- |
| `POST` | `/auth/register` | Публичный | Регистрация нового пользователя (`email`, `password`, `role`) |
| `POST` | `/auth/login` | Публичный | Аутентификация и получение JWT-токена |
| `GET` | `/auth/me` | JWT (`user`, `admin`) | Получение информации о текущем пользователе |
| `GET` | `/api/catalog/products` | JWT (`user`, `admin`) | Получение списка товаров с пагинацией |
| `POST` | `/api/catalog/products` | JWT (`admin`) | Добавление нового товара в каталог |
| `POST` | `/orders` | JWT (`user`, `admin`) | Создание нового заказа (Event Sourcing / Kafka) |
| `POST` | `/orders/{order_id}/pay` | JWT (`user`, `admin`) | Оплата заказа (gRPC вызов Payment Service + RabbitMQ) |
| `POST` | `/orders/{order_id}/cancel` | JWT (`user`, `admin`) | Отмена неоплаченного заказа |
| `GET` | `/orders/{order_id}` | JWT (`user`, `admin`) | Получение актуального состояния заказа из Read Model |
| `GET` | `http://localhost:8006/analytics/summary` | Публичный | Сводная аналитика по заказам и выручке |

### Инструменты мониторинга и инфраструктуры
* **Grafana (дашборды и логи):** `http://localhost:3000` (`admin` / `admin`)
* **Jaeger UI (трассировка):** `http://localhost:16686`
* **Prometheus (метрики):** `http://localhost:9090`
* **Consul UI (Service Discovery):** `http://localhost:8500`
* **RabbitMQ Management:** `http://localhost:15672` (`guest` / `guest`)
* **Kafka UI:** `http://localhost:8088`

---

## Тестирование

### Автоматический End-to-End (E2E) тест
Скрипт `e2e_test.py` проходит полный пользовательский сценарий от регистрации до обновления статистики в аналитике:
```bash
python e2e_test.py
```

### Нагрузочное тестирование (k6)
Сценарий `load_test.js` моделирует 2-минутный тест с ростом нагрузки до 60 виртуальных пользователей (логин → каталог → создание заказа):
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