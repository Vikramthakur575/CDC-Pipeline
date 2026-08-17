"""
Continuously simulates a live application hitting the database:
new orders, status transitions, inventory changes, cancellations, and
occasional hard deletes -- so Debezium has a real mix of insert/update/delete
events to capture, not just a static snapshot.

Usage: python mutate.py
Stop with Ctrl+C.
"""
import random
import time
import psycopg2

DB = dict(host="127.0.0.1", port=5434, dbname="shopdb", user="appuser", password="apppass")

STATUS_FLOW = ["pending", "processing", "shipped", "delivered"]


def get_conn():
    conn = psycopg2.connect(**DB)
    conn.autocommit = True
    return conn


def place_order(cur):
    cur.execute("SELECT id FROM customers ORDER BY random() LIMIT 1")
    customer_id = cur.fetchone()[0]

    cur.execute("SELECT id, price FROM products ORDER BY random() LIMIT %s", (random.randint(1, 4),))
    items = cur.fetchall()

    cur.execute("INSERT INTO orders (customer_id, status, total_amount) VALUES (%s, 'pending', 0) RETURNING id",
                (customer_id,))
    order_id = cur.fetchone()[0]

    total = 0
    for product_id, price in items:
        qty = random.randint(1, 3)
        total += float(price) * qty
        cur.execute(
            "INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES (%s, %s, %s, %s)",
            (order_id, product_id, qty, price),
        )
        cur.execute(
            "UPDATE inventory SET quantity = GREATEST(quantity - %s, 0) WHERE product_id = %s",
            (qty, product_id),
        )

    cur.execute("UPDATE orders SET total_amount = %s WHERE id = %s", (round(total, 2), order_id))
    print(f"  [order] placed #{order_id} (${total:.2f}, {len(items)} items)")


def advance_order_status(cur):
    cur.execute(
        "SELECT id, status FROM orders WHERE cancelled_at IS NULL AND status != 'delivered' "
        "ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if not row:
        return
    order_id, status = row
    next_status = STATUS_FLOW[min(STATUS_FLOW.index(status) + 1, len(STATUS_FLOW) - 1)]
    cur.execute("UPDATE orders SET status = %s WHERE id = %s", (next_status, order_id))
    print(f"  [order] #{order_id} {status} -> {next_status}")


def restock_inventory(cur):
    cur.execute("SELECT product_id FROM inventory ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    if not row:
        return
    product_id = row[0]
    amount = random.randint(20, 100)
    cur.execute("UPDATE inventory SET quantity = quantity + %s WHERE product_id = %s", (amount, product_id))
    print(f"  [inventory] restocked product #{product_id} +{amount}")


def cancel_order(cur):
    cur.execute(
        "SELECT id FROM orders WHERE cancelled_at IS NULL AND status IN ('pending','processing') "
        "ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if not row:
        return
    order_id = row[0]
    cur.execute("UPDATE orders SET status = 'cancelled', cancelled_at = now() WHERE id = %s", (order_id,))
    print(f"  [order] #{order_id} cancelled (soft delete)")


def hard_delete_old_cancelled(cur):
    cur.execute(
        "SELECT id FROM orders WHERE cancelled_at IS NOT NULL ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if not row:
        return
    order_id = row[0]
    cur.execute("DELETE FROM order_items WHERE order_id = %s", (order_id,))
    cur.execute("DELETE FROM orders WHERE id = %s", (order_id,))
    print(f"  [order] #{order_id} hard-deleted (tests DELETE CDC events)")


ACTIONS = (
    [place_order] * 40
    + [advance_order_status] * 30
    + [restock_inventory] * 15
    + [cancel_order] * 10
    + [hard_delete_old_cancelled] * 5
)


def main():
    conn = get_conn()
    cur = conn.cursor()
    print("Simulating live traffic. Ctrl+C to stop.")
    try:
        while True:
            action = random.choice(ACTIONS)
            try:
                action(cur)
            except Exception as e:
                print(f"  [skip] {action.__name__} failed: {e}")
            time.sleep(random.uniform(0.3, 1.5))
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()