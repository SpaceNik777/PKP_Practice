CREATE USER command_app PASSWORD 'command_demo';
CREATE TABLE orders(id text PRIMARY KEY, body jsonb NOT NULL);
CREATE TABLE receipts(key text PRIMARY KEY, request_hash bytea NOT NULL, response jsonb NOT NULL);
CREATE TABLE outbox(seq bigserial PRIMARY KEY, event_id uuid UNIQUE NOT NULL, aggregate_id text NOT NULL, payload jsonb NOT NULL, published boolean NOT NULL DEFAULT false);
CREATE INDEX outbox_pending ON outbox(seq) WHERE NOT published;
GRANT SELECT,INSERT,UPDATE ON orders,receipts,outbox TO command_app;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO command_app;
