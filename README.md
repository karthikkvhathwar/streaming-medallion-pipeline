# Streaming medallion pipeline: Kafka, Java and Apache Doris

A complete Bronze, Silver and Gold pipeline that updates within seconds.
Project for the tutorial on https://www.youtube.com/@techiedudekarthik

| Layer | What it holds | Where |
|---|---|---|
| Bronze | Every message, exactly as it arrived | `bronze.orders_raw` |
| Silver | Clean orders, without duplicates | `silver.orders` |
| Silver | Bad messages, with the reason | `silver.orders_quarantine` |
| Gold | Revenue per day and per customer | `gold.daily_revenue`, `gold.customer_revenue` |
| Gold | Rejected messages per reason | `gold.rejected_messages` |

Orders arrive in Kafka. One Java program (Kafka Streams) fills Bronze and Silver.
Doris loads both from Kafka, and refreshes Gold whenever Silver changes.

You need Docker with about 8 GB of memory. Java and Maven are not needed.

## Run it

    git clone https://github.com/karthikkvhathwar/streaming-medallion-pipeline.git
    cd streaming-medallion-pipeline

    docker compose up -d --build          # the first start downloads a few GB
    docker compose ps -a                  # topics and doris-setup should say "Exited (0)"

    ./scripts/send.sh data/day1.jsonl
    ./scripts/logs.sh
    ./scripts/query.sh "SELECT * FROM bronze.orders_raw"
    ./scripts/query.sh "SELECT * FROM silver.orders ORDER BY order_id"
    ./scripts/query.sh "SELECT * FROM gold.daily_revenue ORDER BY order_date"

Check the total with `SELECT SUM(revenue) FROM gold.daily_revenue`:

| Step | Orders | Revenue |
|---|---|---|
| Send `day1.jsonl` | 4 | 4449 |
| Send `day2.jsonl` | 6 | 8699 |
| Send `day1.jsonl` again | 6 | 8699 |
| Kill the pipeline, send `day3.jsonl`, start it again | 7 | 9299 |
| Allow refunds in `OrderCleaner`, rebuild, replay from Bronze | 8 | 9249 |

For the crash test:

    docker compose kill pipeline
    ./scripts/send.sh data/day3.jsonl
    docker compose start pipeline         # continues after about 40 seconds

After the crash, `docker compose logs pipeline` shows warnings such as `TaskCorruptedException`.
That is expected: the program throws away its local state and rebuilds it from Kafka.

## Change a rule and replay

Change a rule in `OrderCleaner.java`, then:

    docker compose up -d --build pipeline
    ./scripts/replay.sh

Silver and Gold are corrected. Bronze does not change.

One limit: a replay corrects orders and adds missing ones, but it does not delete.
If your new rule is stricter, remove the orders that it now rejects from `silver.orders` yourself.

## If Doris stops loading

    ./scripts/query.sh "SHOW ROUTINE LOAD FOR silver.load_orders\G"
    ./scripts/query.sh "RESUME ROUTINE LOAD FOR silver.load_orders"

## Stop

    docker compose down -v                # also deletes the data, so the next start is clean

This is a learning setup: one broker, no passwords, ports open only to your own computer.

## License

MIT, see [LICENSE](LICENSE).
