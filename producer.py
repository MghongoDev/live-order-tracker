"""Publish fake Kenyan shop orders to Kafka."""

import argparse
import random
import time
import uuid

from faker import Faker
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

TOWNS = [
    "Nairobi",
    "Mombasa",
    "Kisumu",
    "Nakuru",
    "Eldoret",
    "Thika",
    "Nyeri",
    "Meru",
    "Machakos",
    "Naivasha",
    "Kakamega",
    "Kitale",
    "Malindi",
    "Garissa",
    "Kericho",
]

PRODUCTS = {
    "maize flour 2kg": 210,
    "sugar 1kg": 180,
    "milk 500ml": 65,
    "bread 400g": 70,
    "rice 1kg": 160,
    "cooking oil 1L": 320,
    "tea leaves 250g": 150,
    "soap bar": 120,
    "soda 500ml": 80,
    "salt 1kg": 40,
}

fake = Faker("en_KE")


def make_order():
    product = random.choice(list(PRODUCTS))
    return {
        "order_id": str(uuid.uuid4()),
        "town": random.choice(TOWNS),
        "product": product,
        "qty": random.randint(1, 5),
        "unit_price": PRODUCTS[product],
        "ts": time.time(),
        "customer": fake.name(),
        "shop": fake.company(),
    }


def build_producer(bootstrap):
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),
        acks="all",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--rate", type=float, default=1.0, help="orders per second")
    parser.add_argument("--count", type=int, default=0, help="stop after N orders (0 = run forever)")
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate must be greater than 0")

    producer = build_producer(args.bootstrap)
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            order = make_order()
            producer.send(args.topic, key=order["town"], value=order).get(timeout=10)
            sent += 1
            print(
                f"sent {order['order_id']} {order['town']:<10} "
                f"{order['product']:<16} qty={order['qty']}",
                flush=True,
            )
            time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        print(f"sent {sent} orders")


if __name__ == "__main__":
    main()
