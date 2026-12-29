CREATE USER query_reader PASSWORD 'reader_demo';
CREATE USER query_projector PASSWORD 'projector_demo';
CREATE TABLE summaries(id text PRIMARY KEY, version bigint NOT NULL, status text NOT NULL, total_cents bigint NOT NULL, item_count bigint NOT NULL);
CREATE TABLE inbox(event_id uuid PRIMARY KEY, payload_hash bytea NOT NULL);
GRANT SELECT ON summaries TO query_reader;
GRANT SELECT,INSERT,UPDATE ON summaries,inbox TO query_projector;
