# Streaming Silver layer: Kafka, Java and Apache Doris

Project for the tutorial on https://www.youtube.com/@techiedudekarthik

    orders_raw ──> silver-app (Kafka Streams) ──> orders_clean ───────> Doris silver.orders
                                             └──> orders_quarantine ──> Doris silver.orders_quarantine

You need Docker with about 8 GB of memory. Java and Maven are not needed.

## Run it

    git clone https://github.com/karthikkvhathwar/streaming-silver-layer.git
    cd streaming-silver-layer

    docker compose up -d --build          # the first start downloads a few GB
    docker compose ps -a                  # topics and doris-setup should say "Exited (0)"

    ./scripts/send.sh data/day1.jsonl
    ./scripts/logs.sh
    ./scripts/query.sh "SELECT * FROM silver.orders ORDER BY order_id"
    ./scripts/query.sh "SELECT src_offset, reason, raw_message FROM silver.orders_quarantine"

Doris shows new data after a few seconds. Check the total with
`SELECT COUNT(*), SUM(amount) FROM silver.orders`:

| Step | Orders | Revenue |
|---|---|---|
| Send `day1.jsonl` | 4 | 4449 |
| Send `day2.jsonl` | 6 | 8699 |
| Send `day1.jsonl` again | 6 | 8699 |
| Kill the app, send `day3.jsonl`, start the app | 7 | 9299 |

For the crash test:

    docker compose kill silver-app
    ./scripts/send.sh data/day3.jsonl
    docker compose start silver-app       # continues after about 40 seconds

After the crash, `docker compose logs silver-app` shows warnings such as `TaskCorruptedException`.
That is expected: the app throws away its local state and rebuilds it from Kafka.

## If Doris stops loading

    ./scripts/query.sh "SHOW ROUTINE LOAD FOR silver.load_orders\G"
    ./scripts/query.sh "RESUME ROUTINE LOAD FOR silver.load_orders"

## Stop

    docker compose down -v                # also deletes the data, so the next start is clean

This is a learning setup: one broker, no passwords, ports open only to your own computer.

## License

MIT, see [LICENSE](LICENSE).
