# Live order tracker

A Python producer publishes fake Kenyan shop orders to Kafka. A consumer stores each order in PostgreSQL and sends anything it cannot store to a dead-letter topic. SQL queries then show running totals by town and product, and the totals stay correct when the consumer restarts.

![Live run of the producer, consumer and totals query](docs/totals.png)

The image shows a real run on 2026-12-18: six orders are produced, the consumer stores each one, and `make totals` shows the top 12 rows of the table.

## Layout

All documentation lives in this README. The project is small enough that it keeps no separate tutorials, how-to, reference or explanation directories.

| Part | Sections |
|---|---|
| Tutorials | Quick start |
| How-to guides | How-to guides |
| Reference | Make targets, Command-line options, Order fields, Database schema, Configuration, Tests |
| Explanation | Architecture, Delivery and failure handling, Design decisions, Glossary |

Project files:

| Path | Purpose |
|---|---|
| `producer.py` | Generates fake orders and publishes them to Kafka |
| `consumer.py` | Reads orders from Kafka and writes them to PostgreSQL |
| `dashboard.py` | Streamlit app that shows the same totals in a browser |
| `db/init.sql` | Creates the `orders` table and its index |
| `docker-compose.yml` | Runs Kafka and PostgreSQL |
| `Makefile` | Short commands for every common task |
| `tests/test_orders.py` | Tests for the producer, the consumer loop and idempotent inserts |
| `docs/totals.png` | Screenshot used above |

## Quick start

You need Docker with Compose v2 and Python 3 with pip or uv.

With pip:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

With uv:

```bash
uv venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

Both routes leave the interpreter in `.venv`, so run the remaining commands in the same shell. Then start the services:

```bash
make up
make topic
```

`make up` starts Kafka and PostgreSQL and waits for both health checks. `make topic` creates the `orders` topic with three partitions. This step is required because auto topic creation is turned off.

Run the three processes in separate terminals:

```bash
make producer   # terminal 1: one order per second
make consumer   # terminal 2: stores each order
make watch      # terminal 3: totals table, refreshed every 2 seconds
```

Press Ctrl-C to stop any of them. Run `make dashboard` in a fourth terminal to open the same totals in a browser at http://localhost:8501. `make down` stops the containers and keeps the data volumes. `make reset` deletes the containers and the volumes.

## How-to guides

### Watch totals update live

Run `make watch`. It runs the totals query in psql with `\watch 2`, so the table redraws every two seconds. Press Ctrl-C to stop.

For one snapshot, run `make totals`.

### Run a second consumer

Start `make consumer` in a second terminal, then run `make groups`. The output lists the partitions assigned to each member. Both members share the group `order-tracker`, and each partition has one owner.

### Verify catch-up after a restart

Stop the consumer and keep the producer running. Orders pile up on the topic. Start `make consumer` again. The consumer resumes from the last committed offset, stores every waiting order, and `make groups` shows `LAG` return to `0`.

### Check for duplicates

```bash
docker compose exec -T postgres psql -U postgres -d orders \
  -c "SELECT count(*), count(DISTINCT order_id) FROM orders;"
```

The two counts match because `order_id` is the primary key.

### Inspect the dead-letter topic

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders-dlq \
  --from-beginning
```

Each line is the original value of an order the consumer could not store. The consumer sends the value unchanged, so a line is either the original JSON object or the original raw bytes.

### Run the dashboard

Run `make dashboard` and open http://localhost:8501. The app runs the same totals query as `make totals`, refreshes every two seconds, and has a Refresh button that clears its cache.

### Change the produce rate

```bash
python3 producer.py --rate 5 --count 20
```

This sends 20 orders at five per second and then exits.

### Reset everything

Run `make reset`, then `make up` and `make topic`. `db/init.sql` runs again when PostgreSQL initializes the new volume.

## Reference

### Make targets

| Target | What it does |
|---|---|
| `up` | Starts Kafka and PostgreSQL and waits for health checks |
| `topic` | Creates the `orders` topic with three partitions and the `orders-dlq` topic with one partition if they do not exist |
| `producer` | Runs `producer.py` at the default rate of one order per second |
| `consumer` | Runs `consumer.py` in group `order-tracker` |
| `totals` | Prints one totals table sorted by revenue |
| `watch` | Repeats the totals query every two seconds |
| `groups` | Describes group `order-tracker`, its offsets and lag |
| `test` | Runs the test suite |
| `dashboard` | Runs the Streamlit app on port 8501 |
| `down` | Stops the containers and keeps the volumes |
| `reset` | Removes the containers and the volumes |

### Command-line options

`producer.py`:

| Option | Default | Meaning |
|---|---|---|
| `--bootstrap` | `localhost:9092` | Kafka bootstrap server |
| `--topic` | `orders` | Topic to publish to |
| `--rate` | `1.0` | Orders per second; must be greater than 0 |
| `--count` | `0` | Stop after this many orders; `0` runs forever |

`consumer.py`:

| Option | Default | Meaning |
|---|---|---|
| `--bootstrap` | `localhost:9092` | Kafka bootstrap server |
| `--topic` | `orders` | Topic to read from |
| `--group` | `order-tracker` | Consumer group ID |
| `--dsn` | `DATABASE_URL` if set, otherwise the bundled PostgreSQL | PostgreSQL connection string |

### Order fields

Each order is a JSON object with these fields:

| Field | Type | Notes |
|---|---|---|
| `order_id` | string | UUID, unique per order |
| `town` | string | One of the 15 towns in `producer.TOWNS` |
| `product` | string | One of the ten products in `producer.PRODUCTS` |
| `qty` | integer | Random value from 1 to 5 |
| `unit_price` | integer | Price from `producer.PRODUCTS` for the chosen product |
| `ts` | number | Unix timestamp from `time.time()` |
| `customer` | string | Fake name from Faker with the `en_KE` locale |
| `shop` | string | Fake company from Faker with the `en_KE` locale |

### Database schema

`db/init.sql` creates the table once, when PostgreSQL first starts:

```sql
CREATE TABLE IF NOT EXISTS orders (
    order_id uuid PRIMARY KEY,
    town text NOT NULL,
    product text NOT NULL,
    qty integer NOT NULL CHECK (qty > 0),
    unit_price integer NOT NULL CHECK (unit_price > 0),
    ts double precision NOT NULL,
    customer text NOT NULL,
    shop text NOT NULL
);

CREATE INDEX IF NOT EXISTS orders_town_product_idx ON orders (town, product);
```

### Configuration

- Kafka runs one `apache/kafka:4.1.0` container in KRaft mode, with broker and controller roles in the same process.
- PostgreSQL runs `postgres:17` and publishes port 5433 on the host. Kafka publishes port 9092.
- Named volumes `kafka-data` and `pg-data` hold both stores across restarts.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE` is `false`, so `make topic` creates the topics.
- The consumer reads `DATABASE_URL` when set. The `--dsn` option overrides it.
- `make topic` creates `orders-dlq` with one partition. The dashboard uses the same default connection as the consumer.
- Connection details for the bundled PostgreSQL are in `docker-compose.yml`.

### Tests

Run `make test`. The suite has 14 tests:

- Six tests cover the producer: order fields, the town list, catalogue prices, quantity range, unique order IDs and positive revenue.
- Seven tests run the consumer loop against a fake consumer and fake database: one checks a stored and committed order, one checks that a transient database error reconnects and retries, four check that a JSON array, non-JSON bytes, a quantity below one, and a missing field are sent to `orders-dlq` and committed, and one checks that a dead-letter send failure stops the consumer without committing.
- One test inserts the same order twice into the live PostgreSQL table and checks that only one row exists. It skips when PostgreSQL is unreachable or the table is missing.

## Explanation

### Architecture

```
producer.py ──key: town──► topic orders (3 partitions) ──► consumer.py ──► PostgreSQL 17
                                                                               │
                                                                         orders table
```

The producer picks a random product and town, builds an order, and publishes it with the town as the message key. Kafka hashes the key to a partition, so all orders for a town go to the same partition and keep their order.

The consumer runs in group `order-tracker`. Kafka assigns each partition to one member of the group, so up to three consumers can work in parallel. A second consumer takes one or more partitions from the first.

The consumer writes each order with `INSERT ... ON CONFLICT (order_id) DO NOTHING` and commits the Kafka offset after the message is handled. The offset marks progress in the partition; the database row marks the stored order.

### Delivery and failure handling

Delivery is at least once. The write is idempotent, so each order lands in the table once in effect.

For each message the consumer does one of three things:

- Stores the order, then commits the offset.
- Sends a malformed or invalid order (missing fields, wrong types, a constraint violation) to `orders-dlq` with its original key and value, logs an error with the offset, then commits the offset so the consumer can move past it.
- On a connection error, closes the database handle, reconnects with backoff from 1 second to a 30 second cap, and retries the same message. It commits only after that message is stored or dropped. A stop signal ends the retry loop.

The insert and the offset commit are not atomic. If the consumer dies after the insert and before the commit, the next run reads the message again, hits the primary key conflict, and skips the row. The count stays correct.

Other errors, such as a missing table or a bad query, stop the consumer. The committed offset still marks the last handled message, so a restart resumes from there.

Known gaps:

- If the consumer dies after sending to `orders-dlq` and before committing, the message is redelivered and appears in the dead-letter topic twice.
- The dead-letter topic has one partition, so it does not add parallelism.
- There is no tool to replay a dead-letter message back to `orders`.

### Design decisions

**Single Kafka container with KRaft.** `apache/kafka:4.1.0` runs broker and controller roles in one process, which removes ZooKeeper. Auto topic creation is off so the topic definition is explicit in `make topic`.

**Topic keyed by town.** Orders for one town share a partition. Three partitions cap consumer parallelism at three. With 15 towns across three partitions, some partitions carry more towns than others.

**Idempotent storage.** `order_id` is the primary key and the insert ignores conflicts. Redelivered messages add no rows, which covers restarts and the gap between insert and offset commit.

**Compose with named volumes.** The implementation guide puts the Compose file with volumes in its post-MVP list. The project has it from the start, so `make down` keeps data and `make reset` is the explicit way to wipe it.

**Extra order fields.** The guide's minimal schema lists six columns. The producer adds `customer` and `shop` using Faker's Kenyan locale, and the table stores both as required text columns.

**Host port 5433 for PostgreSQL.** The consumer's default connection settings use the host port from `docker-compose.yml`, which is 5433.

**Retry or drop by error class.** Malformed data fails the same way on every attempt, so the consumer drops it and commits. Connection errors usually clear on their own, so the consumer reconnects and retries. The two groups are `DROP_ERRORS` and `RETRY_ERRORS` in `consumer.py`.

**Dead-letter topic.** `orders-dlq` holds the original key and value for anything the consumer cannot store. The consumer commits only after the dead-letter send succeeds, so a bad value is quarantined rather than skipped or lost.

**Raw bytes in the consumer.** The consumer reads values as bytes and parses each one with `json.loads` inside the message loop. A decoder that raises during `poll` would stop the whole consumer, so parsing happens per message and a bad value becomes a dead-letter message instead of a crash.

**Streamlit dashboard.** The dashboard is a read-only client of the same totals query. It adds no write path and no new storage, so the pipeline's delivery guarantees are unchanged.

### Glossary

| Term | Meaning |
|---|---|
| Order | One fake sale with an ID, town, product, quantity, price, timestamp, customer and shop |
| Order ID | UUID that identifies an order and is the primary key |
| Town | One of 15 Kenyan towns listed in `producer.TOWNS` |
| Product | One of ten items in `producer.PRODUCTS` with a fixed unit price |
| Revenue | `qty * unit_price` for an order; summed per town and product in the totals query |
| Topic | Named Kafka log, here `orders` with three partitions |
| Partition | One ordered share of a topic; Kafka assigns partitions to consumer group members |
| Consumer group | Set of consumers that share partitions; here `order-tracker` |
| Offset | Position of a message in a partition; the consumer commits it after handling |
| Lag | Messages in a partition not yet committed by the group; shown by `make groups` |
| Poison message | Message that cannot be stored because of its content |
| Idempotent insert | Insert that leaves the table unchanged when the same order is written again |

## Project status

MVP requirements from the implementation guide are in place. Checks run on 2026-12-18:

- Both services start healthy and the topic has three partitions.
- A live run stored all six produced orders, as shown in the screenshot.
- Catch-up: five orders produced while the consumer was stopped showed total lag 5 under `make groups`. After the consumer restarted, lag returned to 0 and the table held 81 rows with 81 distinct order IDs at that check.
- Partition sharing: two consumers in group `order-tracker` held partitions 2 and 1, shown by `make groups`.
- Live totals: `make watch` refreshed five times in seven seconds.
- Tests: `make test` passed 10 of 10 at that check.

On 2026-12-22 the dead-letter path and dashboard were verified with Docker running:

- Five valid orders were stored. The consumer stayed up after two bad messages: one non-JSON value and one order with `qty` 0.
- Both bad values are present in `orders-dlq` with their original payloads.
- The group had lag 0 on all three partitions, and the table held 94 rows with 94 distinct order IDs.
- The dashboard ran under Streamlit's test harness with no exceptions and returned 67 town/product rows. The per-town revenue aggregation produced Thika 4420, Nairobi 4310 and Meru 3830 at that check.

`make test` passed 14 of 14 with PostgreSQL running.

Order counts grow as the producer runs. Re-run the queries to see current numbers.

## Cost

Both services run as local Docker containers. There are no cloud resources and no cloud bill.
