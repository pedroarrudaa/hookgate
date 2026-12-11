-- 001: sources, destinations, events, deliveries and the attempt log.

-- A source is one sender of webhooks (one URL path). It may hold several secrets during a
-- rotation; any of them verifies.
CREATE TABLE sources (
    id          text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
    secrets     text[] NOT NULL CHECK (cardinality(secrets) BETWEEN 1 AND 4),
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- A destination receives a copy of every event of its source.
CREATE TABLE destinations (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id       text NOT NULL REFERENCES sources (id),
    url             text NOT NULL CHECK (url ~ '^https?://'),
    signing_secret  text NOT NULL,
    max_attempts    integer NOT NULL DEFAULT 12 CHECK (max_attempts BETWEEN 1 AND 50),
    active          boolean NOT NULL DEFAULT true,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- Events are immutable once stored. (source_id, external_id) is the idempotency key: a
-- sender that retries the same webhook-id gets the stored event back, not a second copy.
CREATE TABLE events (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id     text NOT NULL REFERENCES sources (id),
    external_id   text NOT NULL,
    ordering_key  text,
    payload       bytea NOT NULL,
    content_type  text NOT NULL DEFAULT 'application/json',
    received_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_id, external_id)
);

CREATE TYPE delivery_state AS ENUM ('pending', 'delivered', 'dead');

-- One row per (event, destination). A worker owns a row while it holds an unexpired lease;
-- lease_token is the fencing token that every completion must present.
CREATE TABLE deliveries (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id          bigint NOT NULL REFERENCES events (id),
    destination_id    bigint NOT NULL REFERENCES destinations (id),
    state             delivery_state NOT NULL DEFAULT 'pending',
    attempts          integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    lease_token       uuid,
    lease_expires_at  timestamptz,
    last_error        text,
    finished_at       timestamptz,
    UNIQUE (event_id, destination_id),
    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((state = 'pending') = (finished_at IS NULL))
);

-- The claim query scans only pending rows, in due order. A partial index keeps it small:
-- delivered and dead rows, which are most of the table over time, are not in it.
CREATE INDEX deliveries_due ON deliveries (next_attempt_at, id) WHERE state = 'pending';

-- Append-only: one row per HTTP attempt, including attempts whose result was rejected
-- because the worker had lost its lease (accepted = false).
CREATE TABLE delivery_attempts (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_id  bigint NOT NULL REFERENCES deliveries (id),
    attempt_no   integer NOT NULL,
    lease_token  uuid NOT NULL,
    status_code  integer,
    error        text,
    accepted     boolean NOT NULL,
    finished_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX delivery_attempts_delivery ON delivery_attempts (delivery_id);
