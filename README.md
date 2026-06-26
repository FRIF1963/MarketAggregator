# Market Aggregator

## Архитектура

```
src/
├── ExchangeSimulator.Host/     # 3 WebSocket-имитатора бирж (порты 5101–5103)
├── MarketAggregator.Host/      # HTTP API + агрегатор (порт 5000)
├── MarketAggregator.Core/      # Домен: модели, нормализаторы, дедупликация
└── MarketAggregator.Infrastructure/  # WebSocket-клиенты, EF Core, batch writer
tests/
└── MarketAggregator.Tests/
```

## Быстрый старт

### Требования

- .NET 8 SDK

### 1. Запуск имитаторов бирж

```bash
dotnet run --project src/ExchangeSimulator.Host
```

WebSocket-эндпоинты:
- Alpha: `ws://localhost:5101/`
- Beta: `ws://localhost:5102/`
- Gamma: `ws://localhost:5103/`

Админ-API (HTTP, порт 5001):
- `POST /admin/{alpha|beta|gamma}/disconnect` — принудительный обрыв
- `POST /admin/{exchange}/duplicate` — следующий тик будет продублирован

Команды через WebSocket (текст): `disconnect`, `duplicate`

### 2. Запуск агрегатора

```bash
dotnet run --project src/MarketAggregator.Host
```

- Health: `GET http://localhost:5000/health`
- Метрики: `GET http://localhost:5000/metrics`

БД: SQLite-файл `aggregator.db` создаётся автоматически.

### 3. Тесты

```bash
dotnet test
```


### Запись в БД

- `Channel<NormalizedTick>` с bounded capacity (10 000) — backpressure при перегрузке
- Batch writer: пачки по 100 тиков или каждые 200 мс
- Один reader (`SingleReader = true`) — без гонок при формировании batch

### Поведение при ошибке БД

1. До 5 попыток с линейным backoff
2. При исчерпании попыток — тики в ограниченный overflow-буфер (5 000)
3. При переполнении буфера — явный счётчик `droppedTicks` + лог ошибки

Данные **не теряются молча**: либо сохраняются, либо попадают в overflow, либо инкрементируется `DroppedCount` (видно в `/metrics`).

### Переподключение

- Экспоненциальный backoff: 1с → 2с → 4с → … → max 30с
- Бесконечные попытки до отмены `CancellationToken`
- Idle timeout 15с: если нет сообщений, соединение закрывается и инициируется reconnect
- Каждый источник — отдельный `ExchangeFeedConnection` в своей задаче

### Graceful shutdown

При `StopAsync`:
1. Отмена токена фоновых задач
2. Закрытие WebSocket-соединений
3. Drain канала и overflow-буфера в БД (таймаут 30с)


## Проверка сценариев

| Сценарий | Как проверить |
|----------|---------------|
| Нагрузка ~500–1000 тик/с | Запустить оба сервиса, смотреть `/metrics` |
| Обрыв источника | `POST http://localhost:5001/admin/alpha/disconnect` |
| Дубликаты | `POST .../duplicate`, смотреть `duplicateTicks` в метриках |
| Ошибка БД | Удалить/заблокировать `aggregator.db` во время работы |
| Graceful shutdown | Ctrl+C агрегатора, проверить drain в логах |

## Известные ограничения

- SQLite вместо PostgreSQL — для простоты развёртывания; в production — PostgreSQL + connection pooling
- HttpListener для имитаторов (не Kestrel WS) — достаточно для тестового задания
- Нет распределённой дедупликации (single instance)
- Нет OpenTelemetry — только `/metrics` endpoint
- Heartbeat реализован через idle timeout, а не ping/pong фреймы

