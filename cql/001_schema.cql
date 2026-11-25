CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3}
AND durable_writes = true;

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    on_hand bigint,
    reserved bigint,
    last_version bigint,
    updated_at timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY,
    total_on_hand bigint,
    total_reserved bigint,
    last_version bigint,
    updated_at timestamp
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    on_hand bigint,
    reserved bigint,
    last_version bigint,
    updated_at timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.event_history_by_product (
    product_id text,
    processed_at timeuuid,
    event_id uuid,
    event_type text,
    event_version bigint,
    status text,
    supplier_id text,
    original_event text,
    PRIMARY KEY ((product_id), processed_at, event_id)
) WITH CLUSTERING ORDER BY (processed_at DESC, event_id ASC);

CREATE TABLE IF NOT EXISTS warehouse.processed_events_by_product (
    product_id text,
    event_id uuid,
    event_version bigint,
    status text,
    processed_at timestamp,
    PRIMARY KEY ((product_id), event_id)
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    product_id text,
    zone_id text,
    quantity bigint,
    items_json text,
    status text,
    updated_at timestamp
);
