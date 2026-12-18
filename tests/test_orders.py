import time

import psycopg
import pytest

import consumer as consumer_mod
from consumer import DEFAULT_DSN, INSERT_SQL
from producer import PRODUCTS, TOWNS, make_order


def test_order_has_expected_fields():
    order = make_order()
    assert set(order) == {
        "order_id",
        "town",
        "product",
        "qty",
        "unit_price",
        "ts",
        "customer",
        "shop",
    }
    assert order["customer"]
    assert order["shop"]
    assert order["ts"] > 0


def test_orders_use_kenyan_towns():
    seen = {make_order()["town"] for _ in range(300)}
    assert seen <= set(TOWNS)
    assert len(seen) > 1


def test_product_price_matches_catalogue():
    for _ in range(100):
        order = make_order()
        assert order["unit_price"] == PRODUCTS[order["product"]]


def test_qty_is_between_one_and_five():
    for _ in range(100):
        assert 1 <= make_order()["qty"] <= 5


def test_order_ids_are_unique():
    ids = {make_order()["order_id"] for _ in range(300)}
    assert len(ids) == 300


def test_order_revenue_is_positive():
    for _ in range(50):
        order = make_order()
        assert order["qty"] * order["unit_price"] > 0


@pytest.fixture
def db():
    try:
        conn = psycopg.connect(DEFAULT_DSN, autocommit=True, connect_timeout=2)
    except psycopg.OperationalError:
        pytest.skip("Postgres is not reachable")
    try:
        conn.execute("SELECT 1 FROM orders LIMIT 1")
    except psycopg.errors.UndefinedTable:
        conn.close()
        pytest.skip("orders table is not initialized")
    yield conn
    conn.close()


def test_insert_is_idempotent(db):
    order = make_order()
    try:
        db.execute(INSERT_SQL, order)
        db.execute(INSERT_SQL, order)
        count = db.execute(
            "SELECT count(*) FROM orders WHERE order_id = %s",
            (order["order_id"],),
        ).fetchone()[0]
        assert count == 1
    finally:
        db.execute("DELETE FROM orders WHERE order_id = %s", (order["order_id"],))


class FakeMessage:
    def __init__(self, value, offset=0):
        self.value = value
        self.offset = offset


class FakeTopicPartition:
    topic = "orders"
    partition = 0


class FakeConsumer:
    def __init__(self, batches):
        self.batches = list(batches)
        self.commits = 0
        self.closed = False
        self.on_empty = None

    def poll(self, timeout_ms=1000):
        if self.batches:
            return self.batches.pop(0)
        if self.on_empty is not None:
            self.on_empty()
        return {}

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


class FakeDB:
    def __init__(self, fail_times=0, error=None):
        self.fail_times = fail_times
        self.error = error or psycopg.OperationalError("db down")
        self.rows = []
        self.closed = False

    def execute(self, sql, params):
        if self.fail_times:
            self.fail_times -= 1
            raise self.error
        self.rows.append(params["order_id"])

    def close(self):
        self.closed = True


@pytest.fixture
def run_consumer(monkeypatch):
    def start(batches, dbs):
        fake_consumer = FakeConsumer(batches)
        handlers = {}
        monkeypatch.setattr(
            consumer_mod, "build_consumer", lambda *args, **kwargs: fake_consumer
        )
        monkeypatch.setattr(
            consumer_mod.signal,
            "signal",
            lambda signum, handler: handlers.update({signum: handler}),
        )
        monkeypatch.setattr(time, "sleep", lambda seconds: None)

        connections = []

        def fake_connect(dsn, autocommit=True):
            if not dbs:
                raise AssertionError("consumer reconnected more times than expected")
            db = dbs.pop(0)
            connections.append(db)
            return db

        monkeypatch.setattr(consumer_mod.psycopg, "connect", fake_connect)
        fake_consumer.on_empty = lambda: handlers[consumer_mod.signal.SIGINT](None, None)
        consumer_mod.run("localhost:9092", "orders", "test", "fake-dsn")
        return fake_consumer, connections

    return start


def test_successful_order_is_stored_and_committed(run_consumer):
    order = make_order()
    fake_consumer, connections = run_consumer(
        [{FakeTopicPartition(): [FakeMessage(order)]}],
        [FakeDB()],
    )
    assert fake_consumer.commits == 1
    assert fake_consumer.closed
    assert connections[0].rows == [order["order_id"]]


def test_transient_database_error_retries_without_committing(run_consumer):
    order = make_order()
    failing = FakeDB(fail_times=1)
    healthy = FakeDB()
    fake_consumer, connections = run_consumer(
        [{FakeTopicPartition(): [FakeMessage(order)]}],
        [failing, healthy],
    )
    assert failing.closed
    assert healthy.rows == [order["order_id"]]
    assert fake_consumer.commits == 1
    assert len(connections) == 2


def test_poison_message_is_dropped_but_committed(run_consumer):
    fake_consumer, connections = run_consumer(
        [{FakeTopicPartition(): [FakeMessage(["not", "an", "order"])]}],
        [FakeDB()],
    )
    assert connections[0].rows == []
    assert fake_consumer.commits == 1
    assert len(connections) == 1
