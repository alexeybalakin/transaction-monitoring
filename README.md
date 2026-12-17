# Real-time Transaction Monitoring

Система мониторинга финансовых транзакций в реальном времени на базе **Apache Kafka Streams**, **Debezium CDC** и **PostgreSQL**. Принимает платежи через REST API, захватывает изменения из журнала БД, применяет несколько правил выявления мошенничества в скользящих временных окнах и предоставляет API для разбора алертов аналитиком.

## Возможности и отличия от базового примера

Проект реализует полный жизненный цикл обработки подозрительных операций и содержит следующие существенные отличия от учебного примера:

- **Три правила детекции вместо одного:**
  - `HIGH_AMOUNT` — разовая транзакция превышает заданный порог (по умолчанию 5 000 USD).
  - `VELOCITY_COUNT` — частота операций пользователя в скользящем 5-минутном окне (по умолчанию ≥ 5 операций).
  - `VELOCITY_AMOUNT` — суммарный оборот пользователя в скользящем 5-минутном окне (по умолчанию ≥ 15 000 USD).
- **Скользящие (hopping) окна** вместо жёстких tumbling-окон: события не теряются на границах фиксированных интервалов.
- **Хранение алертов в БД и REST API для аналитика:** алерты сохраняются в таблицу `fraud_alerts` со статусами `OPEN` → `IN_REVIEW` → `CONFIRMED_FRAUD` / `FALSE_POSITIVE` и комментарием аналитика.
- **Точечное изменение статуса транзакции:** блокируется или помечается только конкретная подозрительная операция (`CRITICAL` → `BLOCKED`, `HIGH` → `SUSPICIOUS`), а не все транзакции пользователя. При подтверждении ложного срабатывания транзакция возвращается в `APPROVED`.
- **Структурированные события вместо строк:** алерты передаются в топик `rtm.fraud-alerts` в формате JSON (`FraudAlertEvent`), а не текстовой строкой с хрупким парсингом по пробелам.
- **Корректная обработка CDC:** в коннекторе Debezium используется SMT `ExtractNewRecordState` и режим `decimal.handling.mode=string`, что гарантирует передачу плоского JSON с точными суммами `BigDecimal`.
- **Автоматическая регистрация коннектора:** приложение само регистрирует Debezium-коннектор через REST API Kafka Connect при старте (ручной запуск shell-скрипта не обязателен).
- **Устойчивость и наблюдаемость:** валидация входных данных, Dead Letter Topic (`rtm.fraud-alerts.DLT`) для повреждённых сообщений, Spring Boot Actuator и Swagger UI.
- **Автотесты без Docker:** топология проверяется через `TopologyTestDriver`, сервисы — через Mockito, контроллеры — через `@WebMvcTest`.

## Архитектура

```mermaid
flowchart LR
    Client[Клиент / Скрипт нагрузки] -->|POST /api/v1/transactions| API[Transaction Controller]
    API --> DB[(PostgreSQL)]
    DB -->|WAL logical replication| Debezium[Debezium Connect]
    Debezium -->|topic: rtm_server.public.transactions| Kafka[Apache Kafka]
    Kafka --> Streams[Kafka Streams Fraud Detection]
    Streams -->|topic: rtm.fraud-alerts| Kafka
    Kafka --> Listener[Fraud Alert Listener]
    Listener --> DB
    Analyst[Аналитик] -->|GET/PATCH /api/v1/alerts| AlertAPI[Alert Controller]
    AlertAPI --> DB
```

Поток обработки:
1. `POST /api/v1/transactions` сохраняет операцию в PostgreSQL со статусом `NEW`.
2. Debezium читает WAL PostgreSQL и публикует событие вставки/обновления в топик `rtm_server.public.transactions`.
3. Топология Kafka Streams фильтрует события со статусом `NEW` и проверяет правила.
4. При срабатывании правила JSON-событие отправляется в `rtm.fraud-alerts`.
5. Слушатель сохраняет алерт в `fraud_alerts` (с защитой от дублей по паре `transaction_id + rule_code`) и обновляет статус исходной транзакции. Повторное CDC-событие со статусом `SUSPICIOUS`/`BLOCKED` игнорируется топологией, исключая зацикливание.

## Технологический стек

| Компонент | Версия |
|---|---|
| Java (OpenJDK / Temurin) | 17 |
| Spring Boot | 3.4.13 |
| Spring Web / Spring Validation | 6.2.x (в составе Spring Boot 3.4.13) |
| Spring Data JPA / Hibernate | 6.6.39.Final |
| Apache Kafka / Kafka Streams | 3.8.1 (клиент), брокер Confluent Platform 7.5.1 |
| Spring Kafka | 3.3.11 |
| PostgreSQL | 16 (alpine) |
| Debezium Connect | 2.5 (2.5.4.Final) |
| Zookeeper (Confluent) | 7.5.1 |
| Springdoc OpenAPI (Swagger UI) | 2.8.6 |
| Jackson | 2.18.5 |
| PostgreSQL JDBC Driver | 42.7.8 |
| Lombok | 1.18.42 |
| Maven | 3.9+ |
| Docker / Docker Compose | 24+ / v2 |
| JUnit 5 / Mockito / AssertJ / H2 | 5.11.4 / в составе Boot / 2.3.232 (тесты) |

## Структура проекта

```text
transaction-monitoring/
├── docker-compose.yml              # Zookeeper, Kafka, PostgreSQL, Debezium Connect, приложение
├── Dockerfile                      # Multi-stage сборка (Maven -> JRE 17 Alpine)
├── pom.xml
├── README.md
├── scripts/
│   ├── generate-transactions.sh    # Генератор нормальной и мошеннической нагрузки
│   └── register-connector.sh       # Опциональная ручная регистрация коннектора
└── src/
    ├── main/
    │   ├── java/com/rtm/
    │   │   ├── config/             # Топики, Kafka consumer + DLT, OpenAPI, свойства коннектора
    │   │   ├── connector/          # Авто-регистратор Debezium-коннектора
    │   │   ├── controller/         # REST API транзакций и алертов
    │   │   ├── domain/             # JPA-сущности и статусы
    │   │   ├── dto/                # Запросы/ответы API
    │   │   ├── exception/          # Обработка ошибок и 404
    │   │   ├── repository/         # Spring Data JPA репозитории
    │   │   ├── service/            # Бизнес-логика и слушатель алертов
    │   │   └── streams/            # Топология Kafka Streams и правила
    │   └── resources/
    │       └── application.yml
    └── test/java/com/rtm/          # Unit- и MVC-тесты, TopologyTestDriver
```

## Требования к окружению

- **Для запуска в Docker:** Docker Engine 24+ с Docker Compose v2 (Docker Desktop на Windows/macOS или Docker Engine на Linux). Локально установленные Java и Maven не требуются.
- **Для локальной разработки:** JDK 17+, Maven 3.9+, Docker Compose v2.

## Быстрый запуск (всё в Docker)

1. **Склонируйте репозиторий и перейдите в папку проекта:**
   ```bash
   git clone <url-репозитория>
   cd transaction-monitoring
   ```

2. **Запустите сборку и все сервисы одной командой:**
   ```bash
   docker compose up -d --build
   ```
   Первый запуск занимает несколько минут (скачивание образов и Maven-зависимостей). Порядок старта контролируется healthcheck'ами. После запуска приложение автоматически зарегистрирует коннектор `rtm-transactions-connector` в Debezium.

3. **Проверьте состояние сервисов:**
   ```bash
   docker compose ps
   curl http://localhost:8080/actuator/health
   curl http://localhost:8083/connectors/rtm-transactions-connector/status
   ```
   Ожидаемый ответ `/actuator/health`: `{"status":"UP"}`.

4. **Отправьте тестовую транзакцию:**
   ```bash
   curl -X POST http://localhost:8080/api/v1/transactions \
     -H "Content-Type: application/json" \
     -d '{"userId": 1001, "amount": 150.00, "currency": "USD", "channel": "ONLINE"}'
   ```

## Локальный запуск (разработка)

Если вы хотите запускать приложение из IDE или через Maven, а инфраструктуру держать в Docker:

1. Поднимите только инфраструктуру (без сервиса `app`):
   ```bash
   docker compose up -d zookeeper kafka postgres connect
   ```
2. Дождитесь готовности Connect (`curl http://localhost:8083/`) и выполните сборку с тестами:
   ```bash
   mvn clean package
   ```
3. Запустите приложение:
   ```bash
   java -jar target/transaction-monitoring-1.0.0.jar
   ```
   или в режиме разработки:
   ```bash
   mvn spring-boot:run
   ```
   Приложение подключится к PostgreSQL на `localhost:5432`, Kafka на `localhost:9093` и автоматически зарегистрирует коннектор.

## Проверка правил и работа с API

### Автоматическая генерация нагрузки

Скрипт отправляет нормальные платежи и три мошеннических сценария (разовый перевод 6 000, 6 быстрых платежей по 15, 4 платежа по 4 000):

```bash
chmod +x scripts/generate-transactions.sh
./scripts/generate-transactions.sh
```

На Windows скрипт можно выполнить в Git Bash, WSL или повторить сценарии через Swagger UI.

### Ручная проверка сценариев (curl)

**1. Триггер `HIGH_AMOUNT` — крупная транзакция:**
```bash
curl -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -d '{"userId": 202, "amount": 6000.00, "currency": "USD", "channel": "WIRE"}'
```

**2. Триггер `VELOCITY_COUNT` — 5 быстрых операций одного пользователя:**
```bash
for i in {1..5}; do
  curl -X POST http://localhost:8080/api/v1/transactions \
    -H "Content-Type: application/json" \
    -d '{"userId": 303, "amount": 15.00, "currency": "USD", "channel": "ONLINE"}'
done
```

**3. Просмотр открытых алертов:**
```bash
curl "http://localhost:8080/api/v1/alerts?status=OPEN"
```

Пример записи алерта:
```json
[
  {
    "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
    "transactionId": "9b2f3c10-1234-4cde-9f01-123456789abc",
    "userId": 202,
    "ruleCode": "HIGH_AMOUNT",
    "severity": "CRITICAL",
    "reason": "Transaction amount 6000.0000 USD exceeds single-transaction threshold 5000.00",
    "status": "OPEN",
    "analystComment": null,
    "createdAt": "2026-12-17T12:00:05.123Z",
    "updatedAt": "2026-12-17T12:00:05.123Z"
  }
]
```

**4. Проверка статуса транзакции (станет `BLOCKED` для `CRITICAL` или `SUSPICIOUS` для `HIGH`):**
```bash
curl "http://localhost:8080/api/v1/transactions?userId=202"
```

**5. Разбор алерта аналитиком:**
```bash
# Подтверждение мошенничества -> транзакция переходит в CONFIRMED
curl -X PATCH http://localhost:8080/api/v1/alerts/{alertId}/status \
  -H "Content-Type: application/json" \
  -d '{"status": "CONFIRMED_FRAUD", "comment": "Подтверждено: карта украдена"}'

# Либо ложное срабатывание -> транзакция переходит в APPROVED
curl -X PATCH http://localhost:8080/api/v1/alerts/{alertId}/status \
  -H "Content-Type: application/json" \
  -d '{"status": "FALSE_POSITIVE", "comment": "Клиент подтвердил оплату крупной покупки"}'
```

### Справочник REST API

| Метод | Endpoint | Описание |
|---|---|---|
| `POST` | `/api/v1/transactions` | Создать транзакцию (`userId`, `amount`, `currency`, `channel`) |
| `GET` | `/api/v1/transactions/{id}` | Получить транзакцию по ID |
| `GET` | `/api/v1/transactions?userId=...` | Список транзакций пользователя |
| `GET` | `/api/v1/alerts` | Список алертов (опциональные фильтры `status`, `userId`) |
| `GET` | `/api/v1/alerts/{id}` | Получить алерт по ID |
| `PATCH` | `/api/v1/alerts/{id}/status` | Изменить статус алерта и добавить комментарий |
| `GET` | `/actuator/health` | Проверка работоспособности сервиса |
| `GET` | `/actuator/metrics` | Метрики JVM и приложения |
| `GET` | `/swagger-ui.html` | Интерактивная документация OpenAPI |

## Настройка правил детекции

Параметры задаются в `src/main/resources/application.yml` и могут быть переопределены переменными окружения:

```yaml
rtm:
  connect-url: ${RTM_CONNECT_URL:http://localhost:8083}
  connector-auto-register: ${RTM_CONNECTOR_AUTO_REGISTER:true}
  rules:
    high-amount-threshold: 5000.00   # Порог суммы одиночной операции
    velocity-max-count: 5            # Максимум операций в окне
    velocity-max-amount: 15000.00    # Максимум суммы операций в окне
    window-size: 5m                  # Размер скользящего окна
    window-advance: 1m               # Шаг скользящего окна
```

## Запуск тестов

Тесты не требуют запущенного Docker или брокера Kafka:

```bash
mvn clean verify
```

Покрываются:
- логика всех трёх правил и фильтрация обновлений в `FraudDetectionTopologyTest`;
- идемпотентность обработки алертов и смена статусов в `AlertServiceTest`;
- валидация запросов, коды ответов и обработка 404 в `TransactionControllerTest` и `AlertControllerTest`.

## Мониторинг и отладка

- **Swagger UI:** http://localhost:8080/swagger-ui.html
- **Kafka Connect REST API:** http://localhost:8083/connectors
- **Просмотр алертов в Kafka:**
  ```bash
  docker exec -it rtm-kafka kafka-console-consumer \
    --bootstrap-server localhost:29092 \
    --topic rtm.fraud-alerts \
    --from-beginning
  ```
- **Логи приложения:** `docker compose logs -f app`
- **SQL-запросы к БД:**
  ```bash
  docker exec -it rtm-postgres psql -U rtm_user -d transactions_db \
    -c "SELECT status, COUNT(*) FROM transactions GROUP BY status;"
  ```

## Остановка и полная очистка среды

```bash
# Остановить контейнеры
docker compose down

# Остановить контейнеры и удалить тома БД (полный сброс состояния)
docker compose down -v --remove-orphans
```
