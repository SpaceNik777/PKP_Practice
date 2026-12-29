-- +goose Up
-- Миграция обмена сообщениями ПКП-6: заказы OrderFlow,
-- command inbox консьюмера команд и transactional outbox.

CREATE TABLE IF NOT EXISTS orders (
    id          text PRIMARY KEY,
    status      text NOT NULL,
    version     bigint NOT NULL,
    total_cents bigint NOT NULL CHECK (total_cents > 0),
    lines       jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Если таблица orders уже была создана в предыдущих практических работах
-- и содержит данные, дополняем недостающие поля так, чтобы ни одна
-- существующая строка не осталась с NULL — иначе последующий SET NOT NULL
-- упал бы с 23502. Данные не удаляются.
-- Колонки добавляются с DEFAULT: существующие строки сразу получают
-- значение по умолчанию, будущие вставки без явного значения — тоже.
ALTER TABLE orders ADD COLUMN IF NOT EXISTS status text DEFAULT 'PENDING';
ALTER TABLE orders ADD COLUMN IF NOT EXISTS version bigint DEFAULT 1;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS total_cents bigint;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS lines jsonb DEFAULT '[]'::jsonb;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();

-- Бэкфилл строк, оставшихся с NULL (колонка могла уже существовать в
-- legacy-схеме без DEFAULT): status/version — значения по умолчанию
-- домена, lines — пустой список.
UPDATE orders SET status = 'PENDING' WHERE status IS NULL;
UPDATE orders SET version = 1 WHERE version IS NULL;
UPDATE orders SET lines = '[]'::jsonb WHERE lines IS NULL;

-- total_cents выводим из сохранённых строк заказа — домен считает сумму
-- как SUM(quantity * unit_cents), значение выводится из состояния, а не
-- принимается на веру. Строки без вычислимой суммы остаются с 0 и
-- перехватываются проверкой ниже с понятной ошибкой.
UPDATE orders o
SET total_cents = backfill.total
FROM (
    SELECT src.id,
           SUM(COALESCE(item->>'quantity', '0')::bigint
             * COALESCE(item->>'unit_cents', '0')::bigint) AS total
    FROM orders src, jsonb_array_elements(src.lines) AS item
    WHERE src.total_cents IS NULL
      AND jsonb_typeof(src.lines) = 'array'
    GROUP BY src.id
) AS backfill
WHERE o.id = backfill.id;
UPDATE orders SET total_cents = 0 WHERE total_cents IS NULL;

-- NOT NULL симметрично fresh-ветке CREATE TABLE.
ALTER TABLE orders ALTER COLUMN status SET NOT NULL;
ALTER TABLE orders ALTER COLUMN version SET NOT NULL;
ALTER TABLE orders ALTER COLUMN total_cents SET NOT NULL;
ALTER TABLE orders ALTER COLUMN lines SET NOT NULL;

-- +goose StatementBegin
-- CHECK total_cents > 0 добавляется только после проверки существующих
-- данных: строки legacy-данных с total_cents <= 0 (нет вычислимой суммы)
-- дают понятную ошибку вместо молчаливой порчи инварианта. goose откатит
-- транзакцию миграции; после исправления данных (бэкфилл total_cents)
-- миграцию повторяют — она идемпотентна.
DO $$
DECLARE
    violations bigint;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'orders_total_cents_check'
          AND conrelid = 'orders'::regclass
    ) THEN
        SELECT count(*) INTO violations
        FROM orders
        WHERE total_cents <= 0;
        IF violations > 0 THEN
            RAISE EXCEPTION
                'orders_total_cents_check: % строк(и) orders имеют total_cents <= 0 (legacy-данные без вычислимой суммы); транзакция миграции откачена. Восстановление: добавьте legacy-строкам бизнес-данные lines с позициями заказа (ALTER TABLE orders ADD COLUMN IF NOT EXISTS lines jsonb; UPDATE orders SET lines = ''[{"sku":"...","quantity":1,"unit_cents":12900}]''::jsonb) и повторите миграцию',
                violations;
        END IF;
        ALTER TABLE orders
            ADD CONSTRAINT orders_total_cents_check CHECK (total_cents > 0);
    END IF;
END $$;
-- +goose StatementEnd

CREATE TABLE command_inbox (
    consumer_name text NOT NULL,
    message_id    text NOT NULL,
    payload_hash  bytea NOT NULL,
    topic         text NOT NULL,
    partition_id  integer NOT NULL,
    offset_id     bigint NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);

CREATE TABLE outbox_messages (
    id                text PRIMARY KEY,
    aggregate_id      text NOT NULL,
    aggregate_version bigint NOT NULL,
    topic             text NOT NULL,
    message_key       text NOT NULL,
    event_type        text NOT NULL,
    event_version     integer NOT NULL,
    payload           jsonb NOT NULL,
    headers           jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at        timestamptz NOT NULL DEFAULT now(),
    published_at      timestamptz,
    attempts          integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    locked_by         text,
    locked_until      timestamptz,
    last_error        text,
    UNIQUE (aggregate_id, aggregate_version, event_type)
);

-- Частичный индекс неопубликованных сообщений: релей ищет только их.
CREATE INDEX outbox_ready_idx
    ON outbox_messages (next_attempt_at, created_at)
    WHERE published_at IS NULL;

-- +goose Down
DROP TABLE IF EXISTS outbox_messages;
DROP TABLE IF EXISTS command_inbox;
DROP TABLE IF EXISTS orders;
