CREATE DATABASE IF NOT EXISTS silver;

-- SILVER: one row per order. A newer version replaces the older one.
CREATE TABLE IF NOT EXISTS silver.orders (
    order_id    VARCHAR(20)   NOT NULL,
    customer_id VARCHAR(20)   NOT NULL,
    amount      DECIMAL(10,2) NULL,
    order_time  DATETIME      NOT NULL,
    updated_at  DATETIME      NOT NULL
)
UNIQUE KEY (order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1",
    "function_column.sequence_col" = "updated_at"
);

-- SILVER: bad messages, with the reason
CREATE TABLE IF NOT EXISTS silver.orders_quarantine (
    src_topic     VARCHAR(100) NOT NULL,
    src_partition INT          NOT NULL,
    src_offset    BIGINT       NOT NULL,
    reason        VARCHAR(200) NOT NULL,
    raw_message   STRING       NULL
)
UNIQUE KEY (src_topic, src_partition, src_offset)
DISTRIBUTED BY HASH(src_topic) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE ROUTINE LOAD silver.load_orders ON orders
COLUMNS (order_id, customer_id, amount, order_time, updated_at)
PROPERTIES (
    "format" = "json",
    "strict_mode" = "true",
    "max_batch_interval" = "5"
)
FROM KAFKA (
    "kafka_broker_list" = "kafka:29092",
    "kafka_topic" = "orders_silver",
    "property.group.id" = "doris-silver",
    "property.isolation.level" = "read_committed",
    "property.kafka_default_offsets" = "OFFSET_BEGINNING"
);

CREATE ROUTINE LOAD silver.load_quarantine ON orders_quarantine
COLUMNS (src_topic, src_partition, src_offset, reason, raw_message)
PROPERTIES (
    "format" = "json",
    "strict_mode" = "true",
    "max_batch_interval" = "5"
)
FROM KAFKA (
    "kafka_broker_list" = "kafka:29092",
    "kafka_topic" = "orders_quarantine",
    "property.group.id" = "doris-quarantine",
    "property.isolation.level" = "read_committed",
    "property.kafka_default_offsets" = "OFFSET_BEGINNING"
);
