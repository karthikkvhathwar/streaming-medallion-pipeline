CREATE DATABASE IF NOT EXISTS bronze;

-- BRONZE: every message, exactly as it arrived.
-- Topic + partition + offset identify a message, so loading twice is safe.
CREATE TABLE IF NOT EXISTS bronze.orders_raw (
    src_topic     VARCHAR(100) NOT NULL,
    src_partition INT          NOT NULL,
    src_offset    BIGINT       NOT NULL,
    received_at   DATETIME     NOT NULL,
    raw_message   STRING       NULL
)
UNIQUE KEY (src_topic, src_partition, src_offset)
DISTRIBUTED BY HASH(src_topic) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE ROUTINE LOAD bronze.load_orders_raw ON orders_raw
COLUMNS (src_topic, src_partition, src_offset, received_at, raw_message)
PROPERTIES (
    "format" = "json",
    "strict_mode" = "true",
    "max_batch_interval" = "5"
)
FROM KAFKA (
    "kafka_broker_list" = "kafka:29092",
    "kafka_topic" = "orders_bronze",
    "property.group.id" = "doris-bronze",
    "property.isolation.level" = "read_committed",
    "property.kafka_default_offsets" = "OFFSET_BEGINNING"
);
