"""Continuously mutate the database to produce a realistic CDC event stream."""

import os
import random
import time
from datetime import datetime

import psycopg2
import psycopg2.extras

PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "bank_transfer"]
CARRIERS = ["FedEx", "UPS", "DHL", "USPS", "Amazon Logistics"]

STATUS_PIPELINE = ["pending", "processing", "shipped", "delivered"]
PAYMENT_PIPELINE = ["pending", "completed"]


def ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5432)),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


# ------------------------------------------------------------------
# Operations
# ------------------------------------------------------------------

def advance_order_status(cur):
    """Move one order one step forward along the status pipeline."""
    for current, nxt in zip(STATUS_PIPELINE, STATUS_PIPELINE[1:]):
        cur.execute(
            "SELECT id FROM orders WHERE status = %s ORDER BY random() LIMIT 1",
            (current,),
        )
        row = cur.fetchone()
        if row:
            order_id = row[0]
            cur.execute(
                "UPDATE orders SET status = %s, updated_at = NOW() WHERE id = %s",
                (nxt, order_id),
            )
            print(f"[{ts()}] UPDATE order {order_id}: {current} → {nxt}")
            return
    print(f"[{ts()}] No orders to advance")


def advance_payment_status(cur):
    """Move one pending payment to completed."""
    cur.execute(
        "SELECT id FROM payments WHERE status = 'pending' ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if row:
        payment_id = row[0]
        cur.execute(
            "UPDATE payments SET status = 'completed', paid_at = NOW() WHERE id = %s",
            (payment_id,),
        )
        print(f"[{ts()}] UPDATE payment {payment_id}: pending → completed")
    else:
        print(f"[{ts()}] No pending payments to advance")


def insert_new_order(cur):
    """Insert a fresh order with 1–3 items and a pending payment."""
    cur.execute("SELECT id FROM customers ORDER BY random() LIMIT 1")
    customer_id = cur.fetchone()[0]

    cur.execute(
        """
        INSERT INTO orders (customer_id, status, created_at, updated_at, total_amount)
        VALUES (%s, 'pending', NOW(), NOW(), 0)
        RETURNING id
        """,
        (customer_id,),
    )
    order_id = cur.fetchone()[0]

    n_items = random.randint(1, 3)
    cur.execute(
        "SELECT id, price FROM products ORDER BY random() LIMIT %s", (n_items,)
    )
    products = cur.fetchall()

    total = 0.0
    for product_id, price in products:
        qty = random.randint(1, 4)
        unit_price = float(price)
        cur.execute(
            """
            INSERT INTO order_items (order_id, product_id, quantity, unit_price)
            VALUES (%s, %s, %s, %s)
            """,
            (order_id, product_id, qty, unit_price),
        )
        total += unit_price * qty

    total = round(total, 2)
    cur.execute(
        "UPDATE orders SET total_amount = %s WHERE id = %s", (total, order_id)
    )

    cur.execute(
        """
        INSERT INTO payments (order_id, method, status, amount)
        VALUES (%s, %s, 'pending', %s)
        """,
        (order_id, random.choice(PAYMENT_METHODS), total),
    )

    print(
        f"[{ts()}] INSERT order {order_id} "
        f"(customer {customer_id}, {n_items} items, total ${total})"
    )


def delete_cancelled_order(cur):
    """Delete a random cancelled order and its children (10 % chance caller gate)."""
    cur.execute(
        "SELECT id FROM orders WHERE status = 'cancelled' ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if not row:
        print(f"[{ts()}] No cancelled orders to delete")
        return

    order_id = row[0]
    cur.execute("DELETE FROM shipments   WHERE order_id = %s", (order_id,))
    cur.execute("DELETE FROM payments    WHERE order_id = %s", (order_id,))
    cur.execute("DELETE FROM order_items WHERE order_id = %s", (order_id,))
    cur.execute("DELETE FROM orders      WHERE id = %s",       (order_id,))
    print(f"[{ts()}] DELETE order {order_id} (cancelled) + cascade")


# ------------------------------------------------------------------
# Main loop
# ------------------------------------------------------------------

def main():
    print(f"[{ts()}] Connecting to PostgreSQL...")
    conn = connect()
    conn.autocommit = False
    cur = conn.cursor()
    print(f"[{ts()}] Starting change simulation (Ctrl+C to stop)\n")

    ops = [
        (advance_order_status, 0.35),
        (advance_payment_status, 0.30),
        (insert_new_order, 0.25),
    ]

    try:
        while True:
            roll = random.random()

            # 10 % chance: delete a cancelled order
            if roll < 0.10:
                delete_cancelled_order(cur)
            else:
                # weighted choice among the remaining operations
                r = random.random()
                cumulative = 0.0
                for fn, weight in ops:
                    cumulative += weight
                    if r < cumulative:
                        fn(cur)
                        break

            conn.commit()
            time.sleep(5)

    except KeyboardInterrupt:
        print(f"\n[{ts()}] Simulation stopped.")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
