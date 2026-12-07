import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  stages: [
    { duration: '30s', target: 20 },   // Разогрев: плавный рост до 20 виртуальных пользователей
    { duration: '1m', target: 60 },    // Пиковая нагрузка: 60 виртуальных пользователей
    { duration: '30s', target: 0 },    // Остывание: плавное снижение до 0
  ],
  thresholds: {
    http_req_failed: ['rate<0.05'],    // Допускаем менее 5% ошибок
    http_req_duration: ['p(95)<1000'], // 95% запросов быстрее 1 секунды
  },
};

const BASE_URL = 'http://api-gateway:8000';

// Регистрируем пользователя один раз перед стартом нагрузки
export function setup() {
  const email = `loadtest_${Date.now()}@example.com`;
  const password = 'LoadTestPassword123!';

  http.post(
    `${BASE_URL}/auth/register`,
    JSON.stringify({ email: email, password: password, role: 'user' }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  return { email, password };
}

export default function (data) {
  const jsonHeaders = { 'Content-Type': 'application/json' };

  // Логин и получение JWT
  const loginRes = http.post(
    `${BASE_URL}/auth/login`,
    JSON.stringify({ email: data.email, password: data.password }),
    { headers: jsonHeaders }
  );
  check(loginRes, {
    'login status 200': (r) => r.status === 200,
  });

  const token = loginRes.json('access_token');
  if (!token) {
    sleep(1);
    return;
  }

  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${token}`,
  };

  // Просмотр каталога товаров
  const catalogRes = http.get(`${BASE_URL}/api/catalog/products`, {
    headers: authHeaders,
  });
  check(catalogRes, {
    'catalog status 200': (r) => r.status === 200,
  });

  // Создание заказа
  const orderRes = http.post(
    `${BASE_URL}/orders`,
    JSON.stringify({
      items: [{ product_id: 1, qty: 1 }],
      total_amount: 75000,
    }),
    { headers: authHeaders }
  );
  check(orderRes, {
    'order created 201': (r) => r.status === 201,
  });

  sleep(0.5);
}
