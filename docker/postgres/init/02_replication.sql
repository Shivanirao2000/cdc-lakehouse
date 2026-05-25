-- =============================================================
-- 02_replication.sql  —  Logical replication slot + publication
-- =============================================================

-- Create the replication slot Debezium will connect to.
-- pgoutput is the built-in logical decoding plugin (PG 10+).
SELECT pg_create_logical_replication_slot('debezium_slot', 'pgoutput');

-- Publish all CDC-tracked tables so Debezium receives every
-- INSERT / UPDATE / DELETE event.
CREATE PUBLICATION debezium_pub
    FOR TABLE customers, products, orders, order_items, payments, shipments;
