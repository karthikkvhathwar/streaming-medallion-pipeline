CREATE ROUTINE LOAD silver.load_orders ON orders
COLUMNS (order_id, customer_id, amount, order_time, updated_at)
PROPERTIES (
    "format" = "json",
    "strict_mode" = "true",
    "max_batch_interval" = "5"
)
FROM KAFKA (
    "kafka_broker_list" = "kafka:29092",
    "kafka_topic" = "orders_clean",
    "property.group.id" = "doris-orders",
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
