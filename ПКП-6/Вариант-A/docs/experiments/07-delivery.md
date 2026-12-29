# Эксперимент 07: Надёжная доставка (Transactional Outbox + Inbox)

Дата: 20.11.2026. Проект: ПКП-6, вариант A (OrderFlow). Команда `order.create`
запрашивает создание заказа. Команды запуска, идентификаторы и вывод ниже
приведены в том виде, в каком они были зафиксированы в эксперименте.

## Стенд

| Компонент | Факт |
|---|---|
| PostgreSQL | `postgres:18.3-alpine` (образ методички доступен в Docker Hub, `psql` сообщает `PostgreSQL 18.3 on x86_64-pc-linux-musl`) |
| Kafka | `apache/kafka:4.3.1`, KRaft, как в ПКП-5 |
| rpk | через контейнер `docker.redpanda.com/redpandadata/redpanda:v26.2.1` (локальный образ, сеть `pkp06_default`) |
| goose | `goose version: v3.24.3` (`go install github.com/pressly/goose/v3/cmd/goose@v3.24.3`), бинарник `C:\Users\Nikit\go\bin\goose.exe` |
| Go | `go version go1.26.8 windows/amd64`, `CGO_ENABLED=1`, `CC=C:\Users\Nikit\tools\mingw\mingw64\bin\gcc.exe` |
| docker compose | `v2.40.0-desktop.1`, проект `pkp06` |

Порты стенда (проверены `netstat -ano` перед стартом, свободны): postgres
`127.0.0.1:55441`, kafka внешний `127.0.0.1:19096`. Порт `5432` занят чужим
контейнером `steam_trading_bot-postgres-1` — не затрагивался.

Контейнеры проекта: `orderflow-postgres06`, `orderflow-kafka06` (имена отличны
от ПКП-5, чтобы проекты могли сосуществовать). Объём: `pkp06_pgdata`.

## Инфраструктура и миграция

```text
docker compose up -d postgres kafka
docker compose up kafka-init        # создаёт order.commands.v1, order.events.v1, order.results.v1 (3 партиции, RF=1)
```

Проверка топиков через rpk в контейнере (см. `evidence/topics-rpk.txt`):

```text
docker run --rm --network pkp06_default --entrypoint rpk \
  docker.redpanda.com/redpandadata/redpanda:v26.2.1 \
  topic list -X brokers=kafka:19092

NAME               PARTITIONS  REPLICAS
order.commands.v1  3           1
order.events.v1    3           1
order.results.v1   3           1
```

Миграция (воспроизводимо; goose установлен в `C:\Users\Nikit\go\bin`):

```text
goose -dir migrations postgres "postgres://orderflow:orderflow-local@localhost:55441/orderflow?sslmode=disable" up
2026/11/20 18:02:28 OK   00002_messaging.sql (41.92ms)
2026/11/20 18:02:28 goose: successfully migrated database to version: 2
```

Факты, обнаруженные при запуске (честно зафиксированы):

1. `postgres:18.3-alpine` требует монтирование тома в `/var/lib/postgresql`
   (новая схема каталогов 18+); с томом в `/var/lib/postgresql/data` контейнер
   завершается с кодом 1. В `compose.yaml` том смонтирован в `/var/lib/postgresql`.
2. goose не парсит `DO $$ ... $$` без аннотаций — блок обёрнут в
   `-- +goose StatementBegin` / `-- +goose StatementEnd`.
3. Healthcheck kafka `kafka-topics.sh` на `localhost:9092` внутри контейнера
   зависал: анонсируемый слушатель переадресует клиентов на порт 19096, который
   брокер внутри контейнера не открывал. Исправлено: `PLAINTEXT_HOST://:19096`
   в `KAFKA_LISTENERS`, маппинг `127.0.0.1:19096:19096`, healthcheck и внешние
   клиенты используют один порт `19096`.
4. Go-клиенты pgx принимают интервал аренды строкой `lease.String()`
   (`30s`, `1m30s`): проверено `SELECT '30s'::interval, '1m30s'::interval` —
   PostgreSQL парсит обе формы.

## Сквозной поток (эталон методички)

**Отдельная проверка без аварийных флагов (§3.8, 27.12.2026).**
`python audit/run.py --log evidence/audit-new.txt` из каталога варианта A
создаёт временную чистую БД `delivery_audit` и отдельную Kafka; `--log`
принимает только новое имя. `CRASH_AFTER_DB_COMMIT` и `FAIL_AFTER_PUBLISH`
сняты. Перед нагрузкой и отказами отправлена команда `cmd-audit-normal`.
Группа `order-command-v1` зафиксировала позицию 1 после 1:0. В `command_inbox`,
`orders`, `outbox_messages` ровно **1/1/1**, статус PENDING, сумма 12900,
`published_at IS NOT NULL`, `attempts=0`. Тест прочитал `order.created` на 1:0
в `order.events.v1` и сопоставил `event_id` с Outbox, ключ `audit-normal` и
`causation_id` с командой. Журнал: `evidence/audit-delivery-2026-12-27.txt:287`.
Для p99 и нагрузки см. `docs/polling-vs-cdc.md`, для отказа до ACK и poison
см. `docs/delivery-policy.md`. Далее приведён исторический опыт, не этот прогон.

Вторая независимая проверка: `python audit/run.py --race --log evidence/audit-race-new.txt`
при наличии CGO и gcc. См. `evidence/audit-rollback-race-2026-12-27.txt:124–125`:
тест `TestHandleRollsBackWhenOutboxInsertFails` принудительно вызывает нарушение
CHECK на INSERT в Outbox (`23514`) и проверяет откат до 0/0/0 для этой команды.
Строки 264–280: на двух legacy-строках без позиций миграция завершилась
ожидаемым P0001, осталось две строки, только столбец id, Outbox отсутствует.
После добавления `lines` повторный `goose up` довёл БД до v2, оба заказа
PENDING версии 1, суммы 12900 и 4500, `orders_total_cents_check` валиден.
Это синтетическая legacy-БД, не изменение старых заказов.

Команда создания заказа:

```text
PS> .\kafka-producer.exe drop-2026-a2
command_id=8f87ce50a2f236afb925df1ae2fa8e22 order_id=drop-2026-a2 partition=0 offset=1
```

Итог по одной команде (требование методички — ровно по одной строке).
Состояние зафиксировано **после эксперимента B**: релей уже опубликовал
событие из outbox (`published=t`); сразу после обработки команды воркером,
до запуска релея, строка outbox остаётся неопубликованной (`published=f`,
см. `evidence/experiment-A-db-after-crash.txt`):

```text
command_inbox: 1 (message_id=8f87ce50a2f236afb925df1ae2fa8e22)
orders:        1 (drop-2026-a2, PENDING, total_cents=12900)
outbox:        1 (order.created, published=t)
```

## Эксперимент A: краш после коммита в БД, до CommitRecords

Шаги:

```text
TRUNCATE command_inbox, orders, outbox_messages;
kafka-consumer-groups.sh --reset-offsets --group order-command-v1 --topic order.commands.v1 --to-latest --execute
set CRASH_AFTER_DB_COMMIT=1&& order-command-worker.exe   # (запущен через cmd /v:on)
.\kafka-producer.exe drop-2026-a2
```

Код выхода воркера (см. `evidence/experiment-A-exitcode.txt`):

```text
17
```

Журнал воркера (`evidence/experiment-A-worker-crash-stderr.log`):

```text
2026/11/20 18:06:19 CRASH_AFTER_DB_COMMIT=1: exit(17) after db commit before CommitRecords partition=0 offset=1
```

Состояние БД сразу после краша (`evidence/experiment-A-db-after-crash.txt`) —
ровно по одной строке, событие ещё не опубликовано:

```text
command_inbox | order-command-v1 | 8f87ce50a2f236afb925df1ae2fa8e22 | order.commands.v1 | 0 | 1
orders        | drop-2026-a2 | PENDING | version=1 | total_cents=12900
outbox        | f67185cb671cafd50222508037125c61 | order.created | attempts=0 | published=f
```

Штатный рестарт воркера (без переменной). Команда доставляется повторно
(offset не был зафиксирован), inbox возвращает duplicate, транзакция коммитится
без нового эффекта. Журнал: `committed partition=0 offset=1`.

Строки в таблицах не увеличились (`evidence/experiment-A-db-after-restart.txt`):
inbox=1, orders=1, outbox=1 (1 неопубликованное до старта релея).

Смещение зафиксировано (`evidence/experiment-A-offset-committed.txt`):

```text
order.commands.v1 0  CURRENT-OFFSET 2  LOG-END-OFFSET 2  LAG 0
```

Вывод: транзакция БД атомарна (inbox + заказ + outbox), повторная доставка
не порождает второго эффекта, offset закоммичен после обработки.

## Эксперимент B: краш релея после ProduceSync, до MarkPublished

Управляемый сбой — env-гейт `FAIL_AFTER_PUBLISH=1` → `os.Exit(29)` сразу после
успешного `ProduceSync` и до `MarkPublished`. Аренда записи — 5 секунд
(`ORDERFLOW_OUTBOX_LEASE=5s`).

```text
set FAIL_AFTER_PUBLISH=1&& set ORDERFLOW_OUTBOX_LEASE=5s&& outbox-relay.exe
```

Код выхода: `29` (`evidence/experiment-B-relay-exitcode.txt`). Журнал:

```text
2026/11/20 18:10:28 outbox relay started owner=DESKTOP-GL2IPEO:28844 brokers=127.0.0.1:19096 lease=5s batch=50
2026/11/20 18:10:29 FAIL_AFTER_PUBLISH=1: exit(29) after ProduceSync before MarkPublished outbox_id=f67185cb671cafd50222508037125c61 topic=order.events.v1
```

Строка outbox после краша (`evidence/experiment-B-outbox-after-crash.txt`):
сообщение уже в брокере, но `published=f`, попытки не разметились, аренда
принадлежала упавшему релею.

Штатный рестарт релея: после истечения аренды запись захвачена снова
(`attempts` без изменений — публикация в брокер прошла успешно, ошибок не
было), `MarkPublished` выполнен (`evidence/experiment-B-outbox-after-restart.txt`:
`published=t`).

Консольный потребитель с начала лога (`evidence/experiment-B-console-consumer-raw.txt`):

```text
Partition:0 Offset:0 {"event_id": "f67185cb671cafd50222508037125c61", "event_type": "order.created", ...}
Partition:0 Offset:1 {"event_id": "f67185cb671cafd50222508037125c61", "event_type": "order.created", ...}
```

Итог (`evidence/experiment-B-duplicate-event-id.txt`): два сообщения брокера
с одинаковым `event_id=f67185cb671cafd50222508037125c61` на offsets 0 и 1 —
доставка at-least-once подтверждена. `EventID` не меняется при ретраях,
дедупликация по нему — обязанность downstream-инбокса (ПКП-7).

## Дополнительно: доменный отказ → order.results.v1

Невалидная команда (`quantity=0` — недопустимое количество для позиции заказа,
command_id `57e3bf1c71f628a28e77344ab890a930`, отправлена
`kafka-console-producer.sh`). Воркер в той же транзакции записал отказ:

```text
b2a6c92497632950d9b462c7c07708fd | order.create_rejected | order.results.v1 | key=57e3bf1c71f628a28e77344ab890a930 | published=t
```

Заказ не создан (`orders` остался 1 строкой). Консольный потребитель
`order.results.v1` (`evidence/experiment-C-results-consumer.txt`) показал
событие с ключом command_id и payload `{"reason":"invalid_order","order_id":"drop-2026-bad"}`.

## Проверки кода

```text
go version go1.26.8 windows/amd64
go fmt ./...   → exit 0 (per-file вывода нет: все файлы уже соответствовали gofmt)
go vet ./...   → exit 0
go test ./...  → ok по всем пакетам, exit 0
go test -race ./... → ok по всем пакетам, exit 0
```

Полные выводы: `evidence/go-fmt-vet.txt`, `evidence/go-test-race.txt`.
После исправлений независимого ревью ПКП-6 gate повторён, логи:
`evidence/post-review-fix-gate.txt` (fmt/vet),
`evidence/post-review-fix-gate-test.txt` (test),
`evidence/post-review-fix-gate-race.txt` (test -race) и
`evidence/post-review-fix-migration-fresh.txt` /
`evidence/post-review-fix-migration-legacy.txt`
(оба пути миграции: fresh пустая БД и legacy с данными).
Первый пост-фиксный прогон test в `post-review-fix-gate.txt` был red по
детерминированному конфликту общих данных — промежуточный прогон выполнялся
параллельно с поднятой БД для миграционных проверок (пояснение в заголовке
этого файла) — и заменён зелёными финальными
`evidence/post-review-fix-gate-test.txt` и
`evidence/post-review-fix-gate-race.txt`.
Интеграционные тесты (inbox/outbox/handler) выполняются на реальной БД
стенда; тесты воркера (`cmd/order-command-worker`) — unit-уровня, без БД.

## Ограничения и отклонения от текста методички

1. `newEventID()` возвращает `(string, error)` (crypto/rand может ошибиться);
   сигнатуры `domainEvent`/`rejectedResult` возвращают `(outgoing, error)` —
   контракт конверта и топиков не изменён.
2. В `messaging.Command` добавлено поле `traceparent` (omitempty) — требуется
   конвертом ПКП-6; обратная совместимость: поле необязательное.
3. `MarkFailed` релея логирует вторичную ошибку вместе с первичной
   (рекомендация методички), в отличие от `_ =` в примере.
4. Порт методички `5432:5432` заменён на свободный `127.0.0.1:55441`;
   внешний адрес брокера `127.0.0.1:19096` вместо `9092` (задание ПКП-6).
5. Эксперимент A потребовал предварительного `--reset-offsets --to-latest`:
   в топике оставались сообщения пробных запусков. Сам сценарий (краш 17 →
   повторная доставка → дедупликация → коммит offset) выполнен полностью.
