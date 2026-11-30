-- Orders system of record (Aurora PostgreSQL 15+).
-- Every guard the prototype models in prototype/order is a constraint here,
-- so correctness does not depend on application code or on Redis.
-- Accessed only through PgBouncer (transaction pooling).

CREATE TYPE order_status AS ENUM
  ('HELD', 'PAYMENT_PENDING', 'PAID', 'FAILED', 'CANCELLED', 'EXPIRED', 'REFUNDED');

CREATE TYPE payment_status AS ENUM ('UNKNOWN', 'CAPTURED', 'DECLINED', 'REFUNDED');

CREATE TABLE sales (
  sale_id      text PRIMARY KEY,
  venue_id     text        NOT NULL,
  opens_at     timestamptz NOT NULL,
  hold_ttl     interval    NOT NULL DEFAULT '10 minutes',
  max_per_user smallint    NOT NULL DEFAULT 4
);

CREATE TABLE seats (                         -- static venue map, loaded per sale
  sale_id    text NOT NULL REFERENCES sales,
  seat_id    text NOT NULL,                  -- e.g. S017-112
  section_id text NOT NULL,
  tier       text NOT NULL,
  PRIMARY KEY (sale_id, seat_id)
);

-- Orders are hash-partitioned by order_id: writes spread evenly, and every
-- query on the hot path is by order_id. (Partitioning keys must be part of
-- every unique index, which is why seat uniqueness lives in order_seats.)
CREATE TABLE orders (
  order_id        text          NOT NULL,
  sale_id         text          NOT NULL REFERENCES sales,
  user_id         text          NOT NULL,
  hold_id         text          NOT NULL,
  amount_minor    bigint        NOT NULL CHECK (amount_minor >= 0),
  currency        char(3)       NOT NULL,
  status          order_status  NOT NULL,
  hold_expires_at timestamptz   NOT NULL,
  version         bigint        NOT NULL DEFAULT 0,  -- optimistic lock (prototype/order/gormstore)
  created_at      timestamptz   NOT NULL DEFAULT now(),
  updated_at      timestamptz   NOT NULL DEFAULT now(),
  PRIMARY KEY (order_id)
) PARTITION BY HASH (order_id);

CREATE TABLE orders_p0 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE orders_p1 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE orders_p2 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE orders_p3 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE orders_p4 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE orders_p5 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE orders_p6 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE orders_p7 PARTITION OF orders FOR VALUES WITH (MODULUS 8, REMAINDER 7);

CREATE INDEX orders_sweep ON orders (hold_expires_at) WHERE status IN ('HELD', 'PAYMENT_PENDING');
CREATE INDEX orders_user  ON orders (sale_id, user_id);

-- One row per seat per order. `live` is maintained in the same transaction
-- as the order status (true for HELD, PAYMENT_PENDING, PAID).
CREATE TABLE order_seats (
  order_id text    NOT NULL,
  sale_id  text    NOT NULL,
  seat_id  text    NOT NULL,
  live     boolean NOT NULL DEFAULT true,
  PRIMARY KEY (order_id, seat_id),
  FOREIGN KEY (sale_id, seat_id) REFERENCES seats
);

-- THE double-sell guard: a seat can belong to at most one live order,
-- whatever Redis says. Fixes "same seat sold twice" on its own (v0 hotfix).
CREATE UNIQUE INDEX one_live_order_per_seat ON order_seats (sale_id, seat_id) WHERE live;

-- One user, one live order per sale (bot/hoarding guard, mirrors Redis lock).
CREATE TABLE user_live_order (
  sale_id  text NOT NULL,
  user_id  text NOT NULL,
  order_id text NOT NULL,
  PRIMARY KEY (sale_id, user_id)
);

-- Payments: one row per order. order_id is the PSP Idempotency-Key, so the
-- PSP and this table agree on identity; a second charge row is impossible.
CREATE TABLE payments (
  order_id        text           PRIMARY KEY,
  psp_charge_id   text           UNIQUE,
  status          payment_status NOT NULL,
  amount_minor    bigint         NOT NULL,
  attempts        int            NOT NULL DEFAULT 0,
  last_error      text,
  updated_at      timestamptz    NOT NULL DEFAULT now()
);

-- Transactional outbox: written in the same transaction as the state
-- change, published to Kafka orders.v1 (key = order_id) by the relay (CDC).
CREATE TABLE outbox (
  seq         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  order_id    text        NOT NULL,
  event_type  text        NOT NULL,   -- OrderHeld | ChargeRequested | OrderPaid | OrderClosed
  payload     jsonb       NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

-- Consumer-side dedupe for side effects that are not naturally idempotent
-- (emails, ticket issuance): insert-or-skip before acting.
CREATE TABLE processed_events (
  consumer   text   NOT NULL,
  order_id   text   NOT NULL,
  event_type text   NOT NULL,
  PRIMARY KEY (consumer, order_id, event_type)
);

-- PSP settlement feed, loaded every minute from the PSP's list API/webhooks.
CREATE TABLE psp_charges (
  psp_charge_id   text PRIMARY KEY,
  idempotency_key text        NOT NULL,   -- = order_id
  amount_minor    bigint      NOT NULL,
  captured        boolean     NOT NULL,
  refunded        boolean     NOT NULL,
  created_at      timestamptz NOT NULL
);

-- ---------------------------------------------------------------------------
-- Example transactions (the prototype's order.DB methods)
-- ---------------------------------------------------------------------------

-- Reserve (after hold.lua succeeded):
--   BEGIN;
--   INSERT INTO user_live_order VALUES ($sale, $user, $order);        -- unique
--   INSERT INTO orders (...) VALUES (..., 'HELD', $hold_expires_at);
--   INSERT INTO order_seats (order_id, sale_id, seat_id) SELECT $order, $sale, unnest($seats);
--   INSERT INTO outbox (order_id, event_type, payload) VALUES ($order, 'OrderHeld', $json);
--   COMMIT;     -- unique violation => release.lua and tell the client to retry

-- Sweeper (DB first, then release.lua):
--   UPDATE orders SET status = 'EXPIRED', updated_at = now()
--    WHERE order_id = $1 AND status IN ('HELD', 'PAYMENT_PENDING') AND hold_expires_at <= now();
--   UPDATE order_seats SET live = false WHERE order_id = $1;
--   DELETE FROM user_live_order WHERE order_id = $1;

-- Any other status change (payment worker, reconciler), optimistic locking:
--   SELECT status, version FROM orders WHERE order_id = $1;   -- check the transition
--   BEGIN;
--   UPDATE orders SET status = $new, version = version + 1, updated_at = now()
--    WHERE order_id = $1 AND version = $read_version;         -- 0 rows => re-read, re-check
--   INSERT INTO payments ... ON CONFLICT (order_id) DO UPDATE ...;
--   INSERT INTO outbox (order_id, event_type, payload) VALUES (...);
--   COMMIT;

-- ---------------------------------------------------------------------------
-- Reconciliation queries (run every 30 s by the reconciler; any row = page)
-- ---------------------------------------------------------------------------

-- R1. Charged without a paid order (refund automatically after 30 s grace).
SELECT c.psp_charge_id, c.idempotency_key, o.status
  FROM psp_charges c
  LEFT JOIN orders o ON o.order_id = c.idempotency_key
 WHERE c.captured AND NOT c.refunded
   AND (o.order_id IS NULL OR o.status <> 'PAID')
   AND c.created_at < now() - interval '30 seconds';

-- R2. More than one live charge for one order (double charge).
SELECT idempotency_key, count(*)
  FROM psp_charges
 WHERE captured AND NOT refunded
 GROUP BY idempotency_key
HAVING count(*) > 1;

-- R3. Paid order without a captured charge.
SELECT o.order_id
  FROM orders o
  LEFT JOIN psp_charges c ON c.idempotency_key = o.order_id AND c.captured AND NOT c.refunded
 WHERE o.status = 'PAID' AND c.psp_charge_id IS NULL
   AND o.updated_at < now() - interval '2 minutes';   -- settlement feed lag

-- R4. Oversell: should be impossible because of one_live_order_per_seat;
-- kept as a canary in case the index is ever dropped or disabled.
SELECT sale_id, seat_id, count(*)
  FROM order_seats WHERE live
 GROUP BY sale_id, seat_id HAVING count(*) > 1;

-- R5. Stuck reservations: live but past expiry + 5 s (sweeper behind or down).
SELECT order_id, status, hold_expires_at
  FROM orders
 WHERE status IN ('HELD', 'PAYMENT_PENDING')
   AND hold_expires_at < now() - interval '5 seconds';

-- R6. Payments stuck in UNKNOWN (PSP outcome never resolved).
SELECT order_id, attempts, updated_at
  FROM payments
 WHERE status = 'UNKNOWN' AND updated_at < now() - interval '5 minutes';
