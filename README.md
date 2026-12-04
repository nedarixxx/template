# Trip Service (Lab 04)

Сервис управления поездками платформы TripGo. Реализован по принципам Clean Architecture с соблюдением строгой изоляции слоёв, двумя транспортами (HTTP и gRPC), транзакционной целостностью, асинхронным взаимодействием через Kafka/Redpanda и сквозной наблюдаемостью (OpenTelemetry, JSON slog, Jaeger).

---

## Требования

* Go 1.26+ (или 1.24+)
* PostgreSQL 16+
* Docker & Docker Compose
* `protoc` (с плагинами `protoc-gen-go`, `protoc-gen-go-grpc`)
* `make` / `tripgoctl`

---

## Быстрый старт

### Вариант 1. Запуск всего стека через Docker Compose

Запуск PostgreSQL, Jaeger и сервиса одной командой:

```bash
make up
# или docker compose up -d --build
```

* **HTTP API:** `http://localhost:8080`
* **gRPC API:** `localhost:9091`
* **Jaeger Web UI:** `http://localhost:22686`
* **PostgreSQL:** `localhost:22032` (логин: `tripgo`, пароль: `tripgo`, база: `tripgo`)

Остановка стека:

```bash
make down
```

### Вариант 2. Локальный запуск через окружение

1. Поднять окружение базы данных, трассировки и Redpanda:
   ```bash
   tripgoctl environment start
   tripgoctl connect
   ```

2. Применить миграции базы данных:
   ```bash
   make migrate
   ```

3. Собрать и запустить сервис:
   ```bash
   make run
   ```

---

## Эндпоинты сервиса

### HTTP API

* `POST /api/v1/trips` — создание поездки (возвращает `201 Created` или `409 Conflict`, если водитель занят).
* `GET /api/v1/trips/{tripId}` — получение информации о поездке (`200 OK` или `404 Not Found`).
* `POST /api/v1/trips/{tripId}/finish` — завершение поездки (`200 OK` или `409 Conflict`, если поездка уже завершена).
* `POST /api/v1/trips/{tripId}/positions` — сохранение координаты поездки (`201 Created`, `400 Bad Request`, `404 Not Found`, `409 Conflict`, если поездка завершена). Автоматически отменяет ожидающий push-запрос в очереди для данной поездки.
* `GET /api/v1/trips/{tripId}/positions` — получение упорядоченной истории координат поездки (`200 OK` или `404 Not Found`).

### Пробы работоспособности (Health Checks)

* `GET /health` — **Liveness probe**: проверка жизнеспособности процесса (возвращает `200 OK` с телом `{"status":"ok"}`).
* `GET /ready` — **Readiness probe**: проверка готовности сервиса обрабатывать трафик (выполняет ping к PostgreSQL, возвращает `200 OK` или `503 Service Unavailable`).

---

## Тестирование и линтинг

* **Unit-тесты бизнес-логики (Domain, UseCase, HTTP, gRPC, Consumer, Worker Pool):**
  ```bash
  make test
  ```

* **Полный прогон с интеграционными тестами базы данных и Kafka:**
  ```bash
  make test-all
  ```

* **Проверка архитектурных границ (depguard):**
  ```bash
  make lint
  ```

* **Генерация отчёта о покрытии:**
  ```bash
  go test -tags=integration -coverprofile=coverage.out ./internal/...
  go tool cover -html=coverage.out -o coverage.html
  ```

---

## Переменные окружения

| Переменная | Описание | Значение по умолчанию |
| --- | --- | --- |
| `HTTP_ADDR` | Адрес HTTP-сервера | `:8080` |
| `GRPC_ADDR` | Адрес gRPC-сервера | `:9091` |
| `LOG_LEVEL` | Уровень логирования (`debug`, `info`, `warn`, `error`) | `info` |
| `SHUTDOWN_TIMEOUT` | Таймаут graceful shutdown | `10s` |
| `DATABASE_URL` | Строка подключения к PostgreSQL | `postgres://tripgo:tripgo@localhost:22032/tripgo?sslmode=disable` |
| `DATABASE_MAX_CONNS` | Максимум соединений в пуле `pgxpool` | `10` |
| `DATABASE_MIN_CONNS` | Минимум соединений в пуле `pgxpool` | `2` |
| `DATABASE_MAX_CONN_LIFETIME` | Время жизни соединения в пуле | `30m` |
| `DATABASE_CONNECT_TIMEOUT` | Таймаут на подключение к БД | `5s` |
| `DATABASE_QUERY_TIMEOUT` | Таймаут на выполнение запроса | `3s` |
| `POSITION_CHECK_INTERVAL` | Интервал запуска сканера устаревших поездок | `30s` |
| `POSITION_STALE_AFTER` | Порог отсутствия координат для признания поездки устаревшей | `60s` |
| `POSITION_WORKERS` | Количество воркеров в пуле отправки пушей | `4` |
| `POSITION_QUEUE_SIZE` | Размер ограниченной очереди задач на опрос координат | `100` |
| `POSITION_BATCH_SIZE` | Размер порции при keyset-пагинации выборки устаревших поездок | `100` |
| `PUSH_TRANSPORT` | Транспорт гейтвея Push Service (`grpc` или `http`) | `grpc` |
| `PUSH_HTTP_URL` | Базовый URL Push Service HTTP API | `http://localhost:8090` |
| `PUSH_GRPC_ADDR` | Адрес Push Service gRPC API | `localhost:9095` |
| `PUSH_REQUEST_TIMEOUT` | Таймаут запроса к Push Service | `1s` |
| `BROKER_BROKERS` | Список брокеров Kafka/Redpanda (через запятую) | `localhost:19092` |
| `TRIP_EVENTS_TOPIC` | Топик исходящих событий о завершении поездки | `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | Топик входящих команд создания поездки | `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | Dead Letter Queue для необработанных команд | `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | Имя consumer-группы Kafka | `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Эндпоинт экспортера OpenTelemetry | `localhost:22317` |

---

## Архитектура проекта

Проект организован по правилам Clean Architecture с контролем направлений зависимостей через линтер `depguard`:

* `internal/domain/trip` — ядро бизнес-логики: сущности, доменные инварианты, статусы и ошибки. Не зависит от внешних слоёв.
* `internal/usecase/trip/...` — сценарии использования (`create`, `get`, `finish`, `position/create`, `position/list`) и оркестрация бизнес-логики. Зависит только от домена и интерфейсов хранилища.
* `internal/http/...` и `internal/grpc/...` — равноправные транспортные слои над одними usecase: маршрутизация, валидация DTO/proto, инкремент метрик и маппинг доменных ошибок.
* `internal/consumer/tripcommands` — обработчик входящих команд создания поездки из Kafka с транзакционной идемпотентностью.
* `internal/gateway/push` — клиенты Push Service (gRPC по умолчанию и HTTP).
* `internal/repository/trip` — персистентность данных в PostgreSQL на базе `pgxpool` и драйвера `otelpgx` (включая inbox-таблицу `processed_commands`).
* `internal/infra/kafka` — producer событий, consumer-группа с ручным коммитом, DLQ и учёт лага.
* `internal/infra/telemetry` — сквозная трассировка OpenTelemetry, сбор метрик и структурированное JSON-логирование `slog` с обогащением контекста `trace_id` и `span_id`.

---

## gRPC и события (Лабораторная работа 04)

### 1. Protobuf и кодогенерация

Контракт сервиса описан в [contracts/proto/trip/v1/trip_service.proto](contracts/proto/trip/v1/trip_service.proto). Генерация OpenAPI-заглушек и protobuf/gRPC кода (`internal/generated/...`) выполняется командой `make generate`:

```bash
make generate
```

Сервер предоставляет методы `tripgo.trip.v1.TripService`:

| Метод | Описание |
| --- | --- |
| `CreateTrip` | Создание новой поездки |
| `GetTrip` | Получение поездки по `trip_id` |
| `FinishTrip` | Завершение активной поездки и публикация события |
| `AddPosition` | Добавление координаты и рассылка в открытые потоки |
| `ListPositions` | Получение истории координат с фильтрами `from`, `to`, `limit` |
| `WatchTripPositions` | Server-streaming подписка на новые координаты активной поездки (★) |

На сервере подключены `grpc_health_v1`, gRPC reflection и цепочка interceptor'ов (`Recover`, `Tracing`, `Logging`, `Metrics` для unary и stream вызовов).

### 2. Маппинг доменных ошибок в gRPC и HTTP

Единая функция маппинга расположена в `internal/grpc/domainerror`:

| Доменная ошибка | gRPC-код | HTTP-код |
| --- | --- | --- |
| `ValidationError` / некорректный запрос | `INVALID_ARGUMENT` | `400` |
| `ErrTripNotFound` | `NOT_FOUND` | `404` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `ErrDriverBusy` | `ALREADY_EXISTS` | `409` |
| Прочие внутренние ошибки | `INTERNAL` | `500` |

### 3. Перевод гейтвея Push Service на gRPC

Интерфейс гейтвея в `internal/worker/positions` и бизнес-код `usecase` не менялись. Выбор реализации задаётся переменной `PUSH_TRANSPORT` (по умолчанию `grpc`):
* `grpc` — использует `internal/gateway/push.GRPCClient` (одно долгоживущее соединение к `PUSH_GRPC_ADDR`, таймаут `PUSH_REQUEST_TIMEOUT` через `context.WithTimeout`, различение кодов `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED` в логах и метрике `tripgo.push.requests`, инъекция W3C TraceContext в gRPC metadata).
* `http` — сохранена HTTP-реализация на `PUSH_HTTP_URL` в качестве резервной опции через env.

### 4. Топики Kafka, ключи и заголовки

| Топик | Назначение | Ключ | Заголовки |
| --- | --- | --- | --- |
| `trip.events.v1` | Публикация `TripCompletedEvent` при завершении поездки | `trip_id` | `event_type` (`trip.completed`), `event_id` (UUID, совпадает с телом), `content-type: application/json`, `traceparent`/`tracestate` |
| `trip.commands.v1` | Потребление `CreateTripCommand` группой `trip-service` | `driver_id` | `content-type: application/json`, опционально `traceparent`/`tracestate` |
| `trip.commands.v1.dlq` | Сообщения, которые не удалось обработать | `driver_id` (оригинальный) | `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at`, трассировочные заголовки |

Ключ `driver_id` для команд гарантирует попадание всех команд по одному водителю в одну партицию и их последовательную обработку. Ключ `trip_id` для событий сохраняет порядок событий одной поездки.

### 5. Обработка ошибок consumer'а и идемпотентность

Consumer читает `trip.commands.v1` с отключённым автокоммитом; партиции обрабатываются параллельно с ограниченной конкурентностью, внутри одной партиции — строго по порядку:

```
Сообщение из trip.commands.v1
   │
   ├─► Невалидный JSON или ошибка валидации ──► DLQ (dlq.reason) + ручной commit
   │
   └─► Транзакция PostgreSQL (TxManager):
          ├─ command_id уже в processed_commands ─► метрика result="duplicate" + ручной commit
          ├─ command_id новый, водитель занят ─────► DLQ (dlq.reason="driver_busy") + ручной commit
          ├─ прочий сбой обработки ───────────────► DLQ (dlq.reason="processing_error") + ручной commit
          └─ успех: INSERT trips + INSERT processed_commands ─► метрика result="success" + ручной commit
```

Оффсет коммитится вручную только после успешной обработки (или после успешной записи в DLQ).

### 6. Где может потеряться событие `TripCompletedEvent`

При завершении поездки транзакция в PostgreSQL (`UPDATE trips` + `trip_status_history`) фиксируется первой, и уже после коммита вызывается публикация `TripCompletedEvent` в Kafka. Ошибка брокера логируется с уровнем `Error` и учитывается в метрике `tripgo.events.published{result="error"}`, но не откатывает транзакцию и не ломает ответ клиенту (`200 OK` / gRPC `OK`).

**Точка потери события:** если между коммитом транзакции в PostgreSQL и подтверждением записи от Kafka процесс упадёт или брокер окажется недоступен, поездка в БД останется в статусе `completed`, а событие `TripCompletedEvent` не попадёт в `trip.events.v1`. Это решается паттерном Transactional Outbox в ЛР5.

### 7. Сквозная трассировка и `WatchTripPositions` (★)

* **W3C TraceContext:** gRPC-интерсепторы и клиент Push Service передают `traceparent`/`tracestate` в gRPC metadata; Kafka producer (`publish` спан с `messaging.destination.name`) записывает контекст в заголовки сообщения, а consumer (`consume` спан) извлекает его и продолжает тот же `trace_id`.
* **`WatchTripPositions`:** подписка реализована через `internal/positionstream.Hub` с буферизованным каналом на каждого подписчика. При сохранении координаты (как по HTTP, так и по gRPC) точка доставляется всем активным подписчикам поездки; при завершении поездки или остановке сервиса потоки корректно закрываются; медленный клиент при переполнении буфера отключается с кодом `RESOURCE_EXHAUSTED` без блокировки остальных подписчиков.

---

## Опрос устаревших поездок (Лабораторная работа 03: Координаты, очередь и worker pool)

### 1. Архитектурная схема

Механизм location push предназначен для актуализации местоположения водителей активных поездок, от которых перестали поступать координаты (связь оборвалась, приложение свернуто, сел аккумулятор):

```
┌──────────────┐     порциями по     ┌────────────────────┐
│   PostgreSQL │ ── POSITION_BATCH ──►│  positions.Scanner │ (запуск по тикеру POSITION_CHECK_INTERVAL,
│  (DB Table   │     (keyset без     │   (Non-Overlapping)│  защита CAS от наложения итераций)
│    trips)    │       OFFSET)       └─────────┬──────────┘
└──────────────┘                               │ Enqueue
                                               ▼
                                     ┌────────────────────┐
                                     │   PriorityQueue    │ (Min-Heap по stale_at, размер POSITION_QUEUE_SIZE,
                                     │  (Thread-Safe MTX) │  дедупликация, отмена Cancel, вытеснение Evict)
                                     └─────────┬──────────┘
                                               │ Dequeue (самые давно не обновлявшиеся первые)
                                               ▼
                                     ┌────────────────────┐
                                     │    Worker Pool     │ (POSITION_WORKERS горутин,
                                     │ (Fixed Goroutines) │  Span OpenTelemetry с trace.Link)
                                     └─────────┬──────────┘
                                               │ Push Service (gRPC / HTTP)
                                               ▼
                                     ┌────────────────────┐
                                     │    Push Service    │ (Команда REQUEST_POSITION)
                                     └────────────────────┘
```

### 2. Параметры конфигурации

Все параметры задаются через переменные окружения (с дефолтными значениями):

* `POSITION_CHECK_INTERVAL` (по умолчанию `30s`): период срабатывания тикера сканера устаревших поездок.
* `POSITION_STALE_AFTER` (по умолчанию `60s`): время отсутствия свежих координат, после которого активная поездка считается устаревшей (`COALESCE(last_position_at, started_at) <= now() - POSITION_STALE_AFTER`).
* `POSITION_WORKERS` (по умолчанию `4`): фиксированное количество параллельных горутин-воркеров, обрабатывающих задачи из очереди.
* `POSITION_QUEUE_SIZE` (по умолчанию `100`): максимальная емкость очереди задач на опрос координат.
* `POSITION_BATCH_SIZE` (по умолчанию `100`): размер порции (батча) при keyset-пагинации выборки устаревших поездок из БД.
* `PUSH_TRANSPORT` (по умолчанию `grpc`): транспорт клиента Push Service (`grpc` или `http`).
* `PUSH_GRPC_ADDR` (по умолчанию `localhost:9095`): адрес Push Service gRPC API.
* `PUSH_HTTP_URL` (по умолчанию `http://localhost:8090`): базовый URL Push Service HTTP API.
* `PUSH_REQUEST_TIMEOUT` (по умолчанию `1s`): таймаут клиента при отправке запроса в Push Service.

### 3. Keyset-пагинация (бонусное задание ★)

Для поддержки десятков тысяч активных поездок без деградации производительности БД:
* Выборка устаревших поездок выполняется батчами размера `POSITION_BATCH_SIZE`.
* Вместо медленного `OFFSET` используется keyset-пагинация по кортежу `(stale_at, id)`:
  ```sql
  WHERE (COALESCE(last_position_at, started_at) > $last_stale_at 
     OR (COALESCE(last_position_at, started_at) = $last_stale_at AND id > $last_id))
  ```
* Запрос полностью покрывается частичным B-Tree индексом:
  ```sql
  CREATE INDEX CONCURRENTLY IF NOT EXISTS trips_stale_active_idx
  ON trips (COALESCE(last_position_at, started_at) ASC, id ASC)
  WHERE (status = 'active');
  ```
* План выполнения (`EXPLAIN ANALYZE`) подтверждает `Index Scan` без `Seq Scan` и сортировки в памяти.
* Счётчик `tripgo.stale_trips.rows_read` фиксирует общее число прочитанных строк из БД.

### 4. Очередь с приоритетом и поведение при переполнении (бонусное задание ★)

Очередь реализована в виде потокобезопасного (`sync.Mutex`) Min-Heap по времени `stale_at` (наиболее давно не обновлявшиеся поездки извлекаются первыми):

1. **Дедупликация (`ResultDuplicate`):**
   * Если поездка уже находится в очереди или в данный момент опрашивается воркером (`inFlight`), повторная попытка добавления игнорируется без создания дублирующих задач.

2. **Отмена при поступлении координаты (`Cancel`):**
   * При вызове эндпоинта `POST /api/v1/trips/{tripId}/positions` (или gRPC `AddPosition`) UseCase вызывает `canceler.Cancel(tripID)`.
   * Если задача ещё ждёт в куче, она удаляется из очереди до отправки пуша. Если задача уже выполняется воркером, отметка `in-flight` сохраняется до ответа Push Service, чтобы не ушли два параллельных запроса.

3. **Поведение при переполнении очереди (`capacity == POSITION_QUEUE_SIZE`):**
   * Если входящая поездка **старше** (время `stale_at` меньше), чем самая «свежая» поездка из находящихся в очереди:
     * Самая свежая поездка извлекается из очереди и **вытесняется** (`ResultEvicted`).
     * Входящая старая поездка вставляется в очередь на её место.
   * Если входящая поездка **свежее**, чем самая свежая в очереди:
     * Входящая поездка **отбрасывается** (`ResultDropped`), метрика `tripgo.position_requests` увеличивается с атрибутом `result="dropped"`.
     * Сканер прекращает чтение дальнейших батчей в текущем тике.

---

## Принятые решения (Лабораторная работа 02: Наблюдаемость и развёртывание)

### 1. Структурированное логирование (slog + Middleware)

* Использован стандартный пакет `log/slog` с выводом в формате JSON (`slog.NewJSONHandler`).
* Реализован кастомный обработчик `traceHandler`, который перехватывает записи логов и извлекает текущие `trace_id` и `span_id` из OpenTelemetry span context (W3C standard), автоматически обогащая каждую строку лога.
* Middleware `Logging` фиксирует каждый завершённый запрос с атрибутами `method`, `route`, `status`, `duration_ms`.

### 2. Распределённая трассировка (OpenTelemetry + Jaeger)

* Инициализирован глобальный `TracerProvider` с OTLP экспортёром.
* Входящие HTTP и gRPC-запросы обогащаются спанами через middleware/interceptor `Tracing`, поддерживающие распространение контекста по W3C TraceContext.
* Запросы к PostgreSQL трассируются драйвером `otelpgx`.

### 3. Сбор метрик (OpenTelemetry Metrics)

* Зарегистрирован `MeterProvider` с бизнес- и транспортными метриками (HTTP, gRPC, Worker Pool, Push Gateway, Kafka Producer/Consumer/DLQ/Lag).

### 4. Пробы готовности и жизнеспособности (Liveness & Readiness)

* `/health` возвращает статус `200 OK` при работающем процессе сервера.
* `/ready` выполняет реальный `Ping(ctx)` к пулу базы данных PostgreSQL (`pgxpool.Pool`).
* gRPC сервер предоставляет `grpc_health_v1` и reflection.

### 5. Graceful Shutdown

* Сервис слушает `SIGINT` и `SIGTERM` и в рамках `SHUTDOWN_TIMEOUT` останавливает HTTP (`server.Shutdown` с принудительной отменой `BaseContext` по истечении drain-бюджета), закрывает стримы `PositionHub`, вызывает `grpcServer.GracefulStop()`, останавливает сканер и пул воркеров, дорабатывает текущее сообщение и закрывает Kafka consumer, затем закрывает `pgxpool` и сбрасывает телеметрию.

### 6. Контейнеризация и оркестрация (Docker & Compose)

* Multi-stage `Dockerfile` + `docker-compose.yml`.

---

## Архитектурные решения (Лабораторная работа 01)

### 1. Уровень изоляции транзакций

Выбран уровень изоляции **`Read Committed`** (стандартный для PostgreSQL).

### 2. Менеджер транзакций (TxManager)

Реализован паттерн контекстного менеджера с методом `Do(ctx, fn)` с поддержкой вложенных транзакций и откатом при ошибках и паниках.

### 3. Запрет одновременных активных поездок

В таблице `trips` создан частичный уникальный индекс `trips_driver_active_idx` по `(driver_id) WHERE (status = 'active')`.

### 4. Конкурентное завершение поездки

Завершение выполняется атомарным SQL-запросом `UPDATE trips SET status = 'completed', ... WHERE id = $2 AND status = 'active'`.
