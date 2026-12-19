CREATE DATABASE IF NOT EXISTS silver;

-- One row per order. A newer version replaces the older one.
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

-- Bad messages. Topic + partition + offset identify a message, so loading twice is safe.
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
