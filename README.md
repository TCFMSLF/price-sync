# Price Sync — Механизм «Триггер на изменение цен в ERP»

Система надёжной событийной синхронизации цен между ERP-системой и онлайн-каталогом (e-commerce) на базе паттерна **Transactional Outbox**, **Apache Kafka** и идемпотентного **Consumer** с поддержкой двух вариантов публикации событий: **Python Polling Publisher** и **Debezium CDC**.

## 1. Описание решаемой задачи

При изменении цены товара в ERP необходимо гарантированно и с минимальной задержкой обновить цену в онлайн-каталоге без распределённых транзакций (2PC) и без прямого доступа между базами данных сервисов.

Реализованные гарантии:
- атомарное сохранение новой цены и события в таблице `outbox` в одной транзакции БД ERP;
- доставка **at-least-once** в Kafka-топик `price-updates` (3 партиции, партиционирование по `productId`);
- идемпотентная обработка на стороне каталога (таблица `processed_events`, защита от дублей и устаревших версий `priceVersion`, проверка совпадения валюты, таблица `failed_events` для некорректных сообщений);
- мониторинг `Consumer Lag`, внутренней задержки обработки (`Catalog DB`) и фактической сквозной задержки до `Catalog API`, настраиваемые оповещения.

## 2. Архитектура системы

```mermaid
flowchart LR
    ERP_UI[ERP UI NiceGUI :8003] -->|HTTP PATCH| ERP_API[ERP FastAPI :8000]
    ERP_API -->|1 транзакция| ERP_DB[(PostgreSQL erp: products + outbox)]
    ERP_DB -->|Вариант A: polling 50 мс| PUB[Python Outbox Publisher]
    ERP_DB -->|Вариант B: WAL + Outbox Router| DBZ[Debezium Kafka Connect :8083]
    PUB -->|Kafka topic: price-updates| KAFKA[(Apache Kafka :9092, 3 partitions)]
    DBZ -->|Kafka topic: price-updates| KAFKA
    KAFKA --> CONS[Catalog Consumer]
    CONS -->|Идемпотентная запись| CAT_DB[(PostgreSQL catalog)]
    CAT_DB --> CAT_API[Catalog FastAPI :8001]
    CAT_API -->|HTTP GET /products, /monitoring| CAT_UI[Catalog UI NiceGUI :8002]
```

## 3. Используемые технологии

- **Язык и среда:** Python 3.12, менеджер пакетов `uv`
- **Backend API:** FastAPI, Uvicorn, Pydantic v2, SQLAlchemy 2.x, Psycopg 3
- **Веб-интерфейсы:** NiceGUI, HTTPX
- **Брокер и CDC:** Apache Kafka 3.9 (KRaft), Kafka UI, Debezium Connect 2.7 (`Outbox Event Router`)
- **База данных:** PostgreSQL 16 (`wal_level=logical`)
- **Инфраструктура и качество кода:** Docker Compose, Pytest, Ruff, JSON Schema

## 4. Требования к окружению

- Python `3.12` (`>=3.12,<3.13`)
- `uv` (`>=0.5`)
- Docker и Docker Compose v2
- Свободные порты: `5433` (PostgreSQL), `9092` (Kafka), `8080` (Kafka UI), `8083` (Kafka Connect, при использовании Debezium), `8000` (ERP API), `8001` (Catalog API), `8002` (Catalog UI), `8003` (ERP UI)

## 5. Установка и запуск с чистого состояния

1. Клонируйте репозиторий и создайте `.env`:
   ```bash
   cp .env.example .env
   ```
   *(На Windows в `cmd`: `copy .env.example .env`)*
2. Установите зависимости:
   ```bash
   uv sync --all-packages --locked
   ```
3. Поднимите инфраструктуру с чистого состояния и загрузите стартовые товары:
   ```bash
   docker compose --profile debezium down -v
   docker compose up -d --wait postgres kafka
   docker compose up -d kafka-ui kafka-init
   docker compose wait kafka-init
   uv run --package erp-sim python -m erp_sim.seed
   uv run --package catalog python -m catalog.seed
   ```
   *(При установленном `make` достаточно: `make install && make demo-reset`).*

## 6. Запуск механизмов публикации: Python Polling Publisher и Debezium

> **Важно:** Python Polling Publisher и Debezium **не должны работать одновременно** с одной таблицей `outbox`, чтобы не создавать конкурирующую публикацию. Перед переключением режима необходимо остановить предыдущий механизм публикации и выполнять сравнительные замеры на чистом стенде.

### Режим A: Python Polling Publisher (по умолчанию)
Убедитесь, что `kafka-connect` остановлен (`docker compose --profile debezium stop kafka-connect`), и запустите компоненты в отдельных терминалах:
```bash
uv run --package erp-sim uvicorn erp_sim.api:app --port 8000
uv run --package erp-sim python -m erp_sim.publisher
uv run --package catalog uvicorn catalog.api:app --port 8001
uv run --package catalog python -m catalog.consumer
```

### Режим B: Debezium CDC (Kafka Connect)
1. Остановите `erp_sim.publisher`, если он запущен.
2. Поднимите Debezium и зарегистрируйте коннектор `erp-outbox-connector`:
   ```bash
   docker compose --profile debezium up -d --wait kafka-connect
   uv run python scripts/debezium.py register
   uv run python scripts/debezium.py status
   ```
3. Запустите ERP API, Catalog API и Catalog Consumer (**без** `erp_sim.publisher`):
   ```bash
   uv run --package erp-sim uvicorn erp_sim.api:app --port 8000
   uv run --package catalog uvicorn catalog.api:app --port 8001
   uv run --package catalog python -m catalog.consumer
   ```
*(При работе с `make`: `make demo-reset-debezium`).*

## 7. Пользовательские интерфейсы (NiceGUI)

При запущенных `ERP API` (`:8000`) и `Catalog API` (`:8001`) запустите интерфейсы:
- **Интерфейс ERP (`http://127.0.0.1:8003`):**
  ```bash
  uv run --package erp-sim python -m erp_sim.ui
  ```
  Позволяет просматривать товары ERP, менять цену товара, получать уведомления о сохранении/конфликтах и отслеживать последние события `outbox`.
- **Интерфейс онлайн-каталога (`http://127.0.0.1:8002`):**
  ```bash
  uv run --package catalog python -m catalog.ui
  ```
  Отображает актуальные цены и версии товаров, автоматически обновляет данные, визуально подсвечивает изменившиеся цены, ведёт ленту изменений и отображает метрики мониторинга и алерты.

## 8. Мониторинг и настройка пороговых значений

В `Catalog API` реализованы эндпоинты:
- `GET /stats` — счётчики обработанных/применённых/пропущенных/ошибочных событий и задержка обработки в БД (`avgMs`, `p95Ms`, `p99Ms`, `maxMs`).
- `GET /monitoring` — раздельные метрики:
  - `processingLatency` — внутренняя задержка обработки события (`occurredAt -> processed_at` в БД каталога);
  - `endToEndLatency` — фактическая сквозная задержка от фиксации изменения в ERP до доступности новой цены через `Catalog API` (передаётся через `POST /monitoring/e2e-samples`);
  - `consumerLag` и `lagHistory` — текущее отставание по партициям и история, собираемая фоновым воркером в `lifespan` каждые `LAG_SAMPLE_INTERVAL_SECONDS` (по умолчанию `2.0` с);
  - `alerts` — активные оповещения с явным указанием метрики (`internal_processing_p99_ms`, `end_to_end_api_p99_ms`, `consumer_lag_growth`, `consumer_lag_total`).
- `GET /monitoring/alerts/config` и `PUT /monitoring/alerts/config` — просмотр и изменение пороговых значений на лету.

Настройка порогов через переменные окружения (`.env`):
- `ALERT_P99_LATENCY_MS=200` — порог `p99` задержки (мс);
- `ALERT_CONSUMER_LAG_THRESHOLD=50` — порог абсолютного `Consumer Lag`;
- `ALERT_LAG_GROWTH_CHECKS=2` — число последовательных замеров роста `Lag` для срабатывания алерта;
- `ALERT_LAG_GROWTH_MIN_DELTA=1` — минимальный прирост `Lag` за серию замеров.

## 9. Запуск автоматизированных тестов

- Проверка стиля и форматирования:
  ```bash
  uv run ruff format --check .
  uv run ruff check .
  ```
- Модульные тесты (без Docker):
  ```bash
  uv run pytest -q
  ```
- Полные модульные и интеграционные тесты (при запущенных `postgres` и `kafka`):
  ```bash
  RUN_INTEGRATION=1 uv run pytest -q
  ```
  *(В Windows `cmd`: сначала `set RUN_INTEGRATION=1`, затем `uv run pytest -q`).*
- Интеграционные тесты Debezium (при запущенном `kafka-connect` и инициализированных БД):
  ```bash
  RUN_DEBEZIUM=1 uv run pytest -v -m debezium
  ```
  *(В Windows `cmd`: сначала `set RUN_DEBEZIUM=1`, затем `uv run pytest -v -m debezium`).*

## 10. Основные сценарии демонстрации

1. **Одиночное изменение цены с проверкой SKU, стоимости, валюты и версии:**
   ```bash
   uv run python scripts/demo.py change --product SKU-001 --price 1450.00
   ```
2. **Серийный замер задержек (ERP commit, ERP → Catalog API, Catalog DB, Lag, Alerts):**
   ```bash
   uv run python scripts/demo.py measure --count 30
   ```
3. **Сквозная синхронизация через UI:** изменение цены в ERP UI (`http://127.0.0.1:8003`) и наблюдение автоматического обновления и подсветки в Catalog UI (`http://127.0.0.1:8002`).
4. **Проверка оповещений:** снижение порога через `PUT /monitoring/alerts/config` (например, `{"p99LatencyMs": 50}`) или запуск в режиме Debezium (`p99 > 200 мс`).
5. **Проверка отказоустойчивости:** кратковременная остановка Kafka (`docker compose stop kafka` → `docker compose start kafka`), перезапуск коннектора Debezium, запуск 2-го экземпляра Consumer с ребалансировкой.

## 11. Результаты испытаний и известные ограничения

### Сравнение производительности: Python Polling Publisher vs Debezium CDC

| Механизм публикации | Серия | Ошибки | Фиксация ERP (avg / p95 / p99 / max) | ERP → Catalog API (avg / p95 / p99 / max) | Catalog DB (avg / p95 / p99 / max) | Lag / Алерты (>200 мс) |
|---|---|---|---|---|---|---|
| **Python Publisher** | 30 | 0 | 11.5 / 16.0 / 31.0 / 31.0 мс | 93.2 / 94.0 / 109.0 / 109.0 мс | 88.5 / 96 / 97 / 97 мс | 0 / 0 |
| **Python Publisher** | 100 | 0 | 8.5 / 16.0 / 16.0 / 31.0 мс | 96.9 / 109.0 / 110.0 / 500.0 мс | 86.9 / 92 / 94 / 99 мс | 0 / 0 |
| **Python Publisher** | 500 | 0 | 9.5 / 16.0 / 31.0 / 31.0 мс | 91.8 / 109.0 / 110.0 / 110.0 мс | 86.5 / 92 / 93 / 94 мс *(окно 100)* | 0 / 0 |
| **Debezium CDC** | 30 | 0 | 11.3 / 16.0 / 47.0 / 47.0 мс | 503.2 / 500.0 / 890.0 / 890.0 мс | 497.6 / 490 / 877 / 877 мс | 0 / 2 (`p99 > 200 мс`) |
| **Debezium CDC** | 100 | 0 | 10.4 / 16.0 / 16.0 / 16.0 мс | 502.9 / 500.0 / 1000.0 / 1000.0 мс | 498.4 / 490 / 986 / 988 мс | 0 / 2 (`p99 > 200 мс`) |
| **Debezium CDC** | 500 | 0 | 10.7 / 16.0 / 16.0 / 31.0 мс | 505.4 / 500.0 / 1000.0 / 1000.0 мс | 498.7 / 492 / 992 / 993 мс *(окно 100)* | 0 / 2 (`p99 > 200 мс`) |

### Результаты проверки отказоустойчивости
- **Временная недоступность PostgreSQL каталога:** подтверждено автотестом (`test_consumer_recovers_after_temporary_postgres_outage`) — Consumer не коммитит offset, возвращает позицию (`seek`), после восстановления БД событие обрабатывается без потерь.
- **Ребалансировка и несколько Consumer:** подтверждено тестом на 3 партициях с 2 Consumer (`test_multiple_consumers_and_rebalancing_without_loss`) — при отключении одного экземпляра второй перехватывает все партиции без потерь и дублей.
- **Перезапуск Kafka и Debezium:** подтверждено стендовым перезапуском брокера Kafka (`SKU-002` успешно синхронизирован) и тестами Debezium (`5 passed`, включая перезапуск контейнера Kafka Connect и восстановление после недоступности Kafka без дублирования).
- **Повторные, устаревшие события и несовпадение валют:** подтверждено автотестами (`duplicate` и `stale` не изменяют актуальную цену).

### Известные ограничения
- В режиме Debezium CDC со стандартным интервалом опроса коннектора (`poll.interval.ms = 500 мс`) задержка составляет ~500 мс (превышает порог `200 мс`, что фиксируется системой оповещений); для достижения `< 200 мс` рекомендуется Python Polling Publisher (`50 мс`) либо тюнинг `poll.interval.ms` коннектора.
- При работе через Debezium таблица `outbox` не модифицируется внешним коннектором (чтение идёт из WAL), поэтому в БД поле `published_at` остаётся `NULL` (в ERP UI при запуске с `PUBLISHER_MODE=debezium` вместо «Ожидает» отображается `WAL / CDC`).
- Локальный стенд использует single-node брокер Kafka и single-node PostgreSQL (фактор репликации `1`).
