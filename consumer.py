"""Consume orders from Kafka and store them in Postgres."""

import argparse
import logging
import os
import signal
import time

import psycopg
from kafka import KafkaConsumer
from kafka.serializer import JsonSerializer

DEFAULT_DSN = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5433 user=postgres password=dev dbname=orders",
)

RETRY_DELAY = 1.0
MAX_RETRY_DELAY = 30.0
DROP_ERRORS = (KeyError, TypeError, psycopg.DataError, psycopg.IntegrityError)
RETRY_ERRORS = (psycopg.InterfaceError, psycopg.OperationalError)

INSERT_SQL = """
INSERT INTO orders (order_id, town, product, qty, unit_price, ts, customer, shop)
VALUES (
    %(order_id)s, %(town)s, %(product)s, %(qty)s,
    %(unit_price)s, %(ts)s, %(customer)s, %(shop)s
)
ON CONFLICT (order_id) DO NOTHING
"""

log = logging.getLogger("consumer")


def build_consumer(bootstrap, topic, group):
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=JsonSerializer(),
    )


def store_order(db, order):
    db.execute(INSERT_SQL, order)


def close_quietly(db):
    try:
        db.close()
    except psycopg.Error:
        pass


def connect_with_retry(dsn, should_stop):
    delay = RETRY_DELAY
    while not should_stop():
        try:
            return psycopg.connect(dsn, autocommit=True)
        except RETRY_ERRORS as exc:
            log.warning(
                "database unavailable (%s); retrying in %.1fs", exc, delay
            )
            time.sleep(delay)
            delay = min(delay * 2, MAX_RETRY_DELAY)
    return None


def store_with_retry(db, dsn, msg, should_stop):
    """Store one message and report 'stored', 'dropped' or 'stopped'.

    Malformed or invalid orders are dropped with an error log. Transient
    connection errors are retried on a fresh connection so the message is
    never skipped and its offset is only committed once handled.
    """
    while not should_stop():
        try:
            store_order(db, msg.value)
            return db, "stored"
        except DROP_ERRORS as exc:
            log.error("dropping order at offset %s: %s", msg.offset, exc)
            return db, "dropped"
        except RETRY_ERRORS as exc:
            log.warning(
                "database error at offset %s (%s); reconnecting", msg.offset, exc
            )
            close_quietly(db)
            db = connect_with_retry(dsn, should_stop)
            if db is None:
                return None, "stopped"
    return db, "stopped"


def run(bootstrap, topic, group, dsn):
    consumer = build_consumer(bootstrap, topic, group)
    stop = False

    def handle_signal(signum, frame):
        nonlocal stop
        stop = True

    def should_stop():
        return stop

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    db = connect_with_retry(dsn, should_stop)
    try:
        while not stop:
            for tp, messages in consumer.poll(timeout_ms=1000).items():
                for msg in messages:
                    if stop:
                        break
                    db, outcome = store_with_retry(db, dsn, msg, should_stop)
                    if outcome in ("stored", "dropped"):
                        consumer.commit()
                    if outcome == "stored":
                        log.info(
                            "stored %s town=%s partition=%s offset=%s",
                            msg.value.get("order_id"),
                            msg.value.get("town"),
                            tp.partition,
                            msg.offset,
                        )
                    if outcome == "stopped":
                        break
    finally:
        consumer.close()
        if db is not None:
            db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--group", default="order-tracker")
    parser.add_argument("--dsn", default=DEFAULT_DSN)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    log.info("consuming %s as group %s", args.topic, args.group)
    run(args.bootstrap, args.topic, args.group, args.dsn)


if __name__ == "__main__":
    main()
