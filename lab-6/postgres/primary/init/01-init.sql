CREATE ROLE replicator WITH REPLICATION LOGIN ENCRYPTED PASSWORD 'replicator_password';
CREATE ROLE courier_app WITH LOGIN PASSWORD 'courier_password';
GRANT CONNECT ON DATABASE courier TO courier_app;
\connect courier
CREATE TABLE orders (
    id BIGSERIAL PRIMARY KEY,
    customer_name TEXT NOT NULL,
    total NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
GRANT USAGE ON SCHEMA public TO courier_app;
GRANT SELECT, INSERT ON TABLE orders TO courier_app;
GRANT USAGE, SELECT ON SEQUENCE orders_id_seq TO courier_app;
