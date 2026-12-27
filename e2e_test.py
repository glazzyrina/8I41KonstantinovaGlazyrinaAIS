import time
import uuid
import requests

GATEWAY_URL = "http://localhost:8085"
ANALYTICS_URL = "http://localhost:8006"

def run_e2e_test():
    email = f"student_{uuid.uuid4().hex[:6]}@example.com"
    password = "SecurePassword123!"

    print("=== ЗАПУСК END-TO-END ТЕСТА ===")

    # Регистрация пользователя
    print(f"\n[1/9] Регистрация пользователя: {email}")
    reg_res = requests.post(
        f"{GATEWAY_URL}/auth/register",
        json={"email": email, "password": password, "role": "user"}
    )
    assert reg_res.status_code == 201, f"Ошибка регистрации: {reg_res.text}"
    print(f"OK (201): {reg_res.json()}")

    # Логин и получение JWT
    print("\n[2/9] Авторизация и получение JWT-токена")
    login_res = requests.post(
        f"{GATEWAY_URL}/auth/login",
        json={"email": email, "password": password}
    )
    assert login_res.status_code == 200, f"Ошибка логина: {login_res.text}"
    token = login_res.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    print(f"OK (200): Токен получен ({token[:25]}...)")

    # Просмотр товаров из каталога
    print("\n[3/9] Запрос списка товаров из каталога")
    cat_res = requests.get(f"{GATEWAY_URL}/api/catalog/products", headers=headers)
    assert cat_res.status_code == 200, f"Ошибка каталога: {cat_res.text}"
    products = cat_res.json()["products"]
    selected_product = products[0]
    product_id = selected_product["id"]
    print(f"OK (200): Получено товаров: {len(products)}. Выбран: {selected_product['name']} (ID={product_id}, {selected_product['price']} руб.)")

    # Проверка остатков на складе ДО заказа (Inventory Service)
    print("\n[4/9] Проверка остатков техники на складе ДО заказа")
    inv_before_res = requests.get(f"{GATEWAY_URL}/api/inventory/{product_id}", headers=headers)
    assert inv_before_res.status_code == 200, f"Ошибка склада: {inv_before_res.text}"
    qty_before = inv_before_res.json()["available_qty"]
    print(f"OK (200): Доступно на складе до заказа: {qty_before} шт.")

    # Запоминаем статистику аналитики ДО создания заказа
    before_analytics = requests.get(f"{ANALYTICS_URL}/analytics/summary").json()

    # Создание заказа
    print("\n[5/9] Создание нового заказа")
    order_payload = {
        "items": [{"product_id": product_id, "qty": 1}],
        "total_amount": selected_product["price"]
    }
    order_res = requests.post(f"{GATEWAY_URL}/orders", json=order_payload, headers=headers)
    assert order_res.status_code == 201, f"Ошибка создания заказа: {order_res.text}"
    order_id = order_res.json()["order_id"]
    print(f"OK (201): Заказ создан, order_id = {order_id}")

    # Оплата заказа (gRPC + события Kafka/RabbitMQ)
    print("\n[6/9] Оплата заказа")
    paid = False
    for attempt in range(1, 4):
        pay_res = requests.post(f"{GATEWAY_URL}/orders/{order_id}/pay", headers=headers)
        if pay_res.status_code == 200:
            print(f"OK (200): Заказ оплачен (попытка {attempt}), tx_id = {pay_res.json()['transaction_id']}")
            paid = True
            break
        print(f"Попытка {attempt}: временный сбой платежного шлюза, повторяем...")
        time.sleep(0.5)
    assert paid, "Не удалось оплатить заказ после 3 попыток"

    # Ждем 1 секунду, чтобы асинхронные консьюмеры Kafka обновили Read Model, Inventory и Analytics
    time.sleep(1.0)

    # Проверка статуса заказа и списания резерва на складе
    print("\n[7/9] Проверка статуса заказа и резервирования товара на складе")
    status_res = requests.get(f"{GATEWAY_URL}/orders/{order_id}", headers=headers)
    assert status_res.status_code == 200, f"Ошибка получения заказа: {status_res.text}"
    order_status = status_res.json()["status"]
    assert order_status == "PAID", f"Ожидался статус PAID, получен {order_status}"

    inv_after_res = requests.get(f"{GATEWAY_URL}/api/inventory/{product_id}", headers=headers)
    qty_after = inv_after_res.json()["available_qty"]
    assert qty_after == qty_before - 1, f"Ожидалось {qty_before - 1} шт., получено {qty_after}"
    print(f"OK (200): Статус заказа -> {order_status}. Остаток на складе уменьшился: {qty_before} -> {qty_after} шт.")

    # Публикация отзыва на купленную технику (Review Service)
    print("\n[8/9] Публикация отзыва на товар в Review Service")
    rev_res = requests.post(
        f"{GATEWAY_URL}/api/reviews",
        json={"product_id": product_id, "rating": 5, "comment": "Отличная техника, быстрая доставка!"},
        headers=headers
    )
    assert rev_res.status_code == 201, f"Ошибка создания отзыва: {rev_res.text}"
    print(f"OK (201): Отзыв опубликован, review_id = {rev_res.json()['review_id']}")

    # Проверка обновления статистики в Analytics Service
    print("\n[9/9] Проверка обновления статистики в Analytics Service")
    after_analytics = requests.get(f"{ANALYTICS_URL}/analytics/summary").json()
    print(f"Статистика ДО:    {before_analytics}")
    print(f"Статистика ПОСЛЕ: {after_analytics}")
    assert after_analytics["total_orders"] > before_analytics["total_orders"], "Счётчик заказов не увеличился"
    assert after_analytics["status_distribution"]["PAID"] > before_analytics["status_distribution"]["PAID"], "Счётчик оплат не увеличился"

    print("\n=== END-TO-END ТЕСТ УСПЕШНО ПРОЙДЕН! ===")

if __name__ == "__main__":
    run_e2e_test()