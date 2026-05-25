"""Seed the database with realistic synthetic data using Faker."""

import os
import random
from datetime import datetime, timedelta

import psycopg2
from faker import Faker

fake = Faker()

CATEGORIES = ["Electronics", "Clothing", "Home & Garden", "Sports", "Books"]
TIERS = ["standard", "silver", "gold", "platinum"]
ORDER_STATUSES = ["pending", "processing", "shipped", "delivered", "cancelled"]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "bank_transfer"]
PAYMENT_STATUSES = ["pending", "completed", "failed", "refunded"]
CARRIERS = ["FedEx", "UPS", "DHL", "USPS", "Amazon Logistics"]


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5432)),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


def progress(label: str, i: int, total: int, step: int = 100):
    if i % step == 0 or i == total:
        print(f"  [{label}] {i}/{total}")


def seed_customers(cur, n: int = 500):
    print(f"\nSeeding {n} customers...")
    ids = []
    for i in range(1, n + 1):
        cur.execute(
            """
            INSERT INTO customers (email, full_name, created_at, country, tier)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id
            """,
            (
                fake.unique.email(),
                fake.name(),
                fake.date_time_between(start_date="-2y", end_date="now"),
                fake.country_code(),
                random.choice(TIERS),
            ),
        )
        ids.append(cur.fetchone()[0])
        progress("customers", i, n)
    return ids


def seed_products(cur, n: int = 200):
    print(f"\nSeeding {n} products...")
    ids = []
    for i in range(1, n + 1):
        category = random.choice(CATEGORIES)
        cur.execute(
            """
            INSERT INTO products (sku, name, category, price, stock_qty, created_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING id
            """,
            (
                fake.unique.bothify(text="SKU-????-####").upper(),
                fake.catch_phrase(),
                category,
                round(random.uniform(5.0, 999.99), 2),
                random.randint(0, 500),
                fake.date_time_between(start_date="-3y", end_date="now"),
            ),
        )
        ids.append(cur.fetchone()[0])
        progress("products", i, n)
    return ids


def seed_orders(cur, customer_ids: list, n: int = 1000):
    print(f"\nSeeding {n} orders...")
    ids = []
    for i in range(1, n + 1):
        created = fake.date_time_between(start_date="-1y", end_date="now")
        updated = created + timedelta(hours=random.randint(0, 72))
        cur.execute(
            """
            INSERT INTO orders (customer_id, status, created_at, updated_at, total_amount)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id
            """,
            (
                random.choice(customer_ids),
                random.choice(ORDER_STATUSES),
                created,
                updated,
                0.00,
            ),
        )
        ids.append(cur.fetchone()[0])
        progress("orders", i, n)
    return ids


def seed_order_items(cur, order_ids: list, product_ids: list, n: int = 2000):
    print(f"\nSeeding {n} order_items...")
    order_totals: dict = {}
    for i in range(1, n + 1):
        order_id = random.choice(order_ids)
        unit_price = round(random.uniform(5.0, 499.99), 2)
        qty = random.randint(1, 5)
        cur.execute(
            """
            INSERT INTO order_items (order_id, product_id, quantity, unit_price)
            VALUES (%s, %s, %s, %s)
            """,
            (order_id, random.choice(product_ids), qty, unit_price),
        )
        order_totals[order_id] = order_totals.get(order_id, 0) + unit_price * qty
        progress("order_items", i, n)

    # Back-fill order total_amount
    for order_id, total in order_totals.items():
        cur.execute(
            "UPDATE orders SET total_amount = %s WHERE id = %s",
            (round(total, 2), order_id),
        )


def seed_payments(cur, order_ids: list, n: int = 900):
    print(f"\nSeeding {n} payments...")
    shuffled = random.sample(order_ids, min(n, len(order_ids)))
    for i, order_id in enumerate(shuffled, 1):
        cur.execute("SELECT total_amount FROM orders WHERE id = %s", (order_id,))
        row = cur.fetchone()
        amount = float(row[0]) if row else round(random.uniform(10, 500), 2)
        paid_at = (
            fake.date_time_between(start_date="-1y", end_date="now")
            if random.random() > 0.15
            else None
        )
        cur.execute(
            """
            INSERT INTO payments (order_id, method, status, amount, paid_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                order_id,
                random.choice(PAYMENT_METHODS),
                random.choice(PAYMENT_STATUSES),
                amount,
                paid_at,
            ),
        )
        progress("payments", i, n)


def seed_shipments(cur, order_ids: list, n: int = 700):
    print(f"\nSeeding {n} shipments...")
    shuffled = random.sample(order_ids, min(n, len(order_ids)))
    for i, order_id in enumerate(shuffled, 1):
        shipped_at = fake.date_time_between(start_date="-1y", end_date="now")
        delivered = (
            shipped_at + timedelta(days=random.randint(1, 14))
            if random.random() > 0.3
            else None
        )
        cur.execute(
            """
            INSERT INTO shipments (order_id, carrier, tracking_number, shipped_at, delivered_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                order_id,
                random.choice(CARRIERS),
                fake.bothify(text="??##########").upper(),
                shipped_at,
                delivered,
            ),
        )
        progress("shipments", i, n)


def main():
    print("Connecting to PostgreSQL...")
    conn = connect()
    conn.autocommit = False
    cur = conn.cursor()

    try:
        customer_ids = seed_customers(cur, 500)
        conn.commit()

        product_ids = seed_products(cur, 200)
        conn.commit()

        order_ids = seed_orders(cur, customer_ids, 1000)
        conn.commit()

        seed_order_items(cur, order_ids, product_ids, 2000)
        conn.commit()

        seed_payments(cur, order_ids, 900)
        conn.commit()

        seed_shipments(cur, order_ids, 700)
        conn.commit()

        print("\nSeed complete.")
    except Exception as exc:
        conn.rollback()
        print(f"Error: {exc}")
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
