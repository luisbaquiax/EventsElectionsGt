CREATE SCHEMA pruebas;
CREATE TABLE pruebas.outbox_event (
    id UUID PRIMARY KEY, aggregate_type VARCHAR(50) NOT NULL, aggregate_id VARCHAR(50) NOT NULL,
    event_type VARCHAR(100) NOT NULL, event_version INT NOT NULL DEFAULT 1,
    routing_key VARCHAR(150) NOT NULL, trace_id VARCHAR(64), payload JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ, attempts INT NOT NULL DEFAULT 0, last_error VARCHAR(500)
);
CREATE TABLE pruebas.processed_event (
    event_id UUID NOT NULL, consumer VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (event_id, consumer)
);
CREATE TABLE pruebas.efecto (valor VARCHAR(50) NOT NULL, traza VARCHAR(64));
