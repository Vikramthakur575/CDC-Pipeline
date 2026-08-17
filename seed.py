"""
Run once after the stack is up to populate baseline data.
Usage: python seed.py
"""
import random
import psycopg2
from faker import Faker

fake = Faker()

DB = dict(host="127.0.0.1", port=5434, dbname="shopdb", user="appuser", password="apppass")

CATEGORIES = ["electronics", "home", "books", "clothing", "toys", "grocery"]

N_CUSTOMERS = 500
N_PRODUCTS = 150


def main():
    conn = psycopg2.connect(**DB)
    conn.autocommit = True
    cur = conn.cursor()

    print(f"Seeding {N_CUSTOMERS} customers...")
    customer_rows = [(fake.name(), fake.unique.email()) for _ in range(N_CUSTOMERS)]
    cur.executemany("INSERT INTO customers (name, email) VALUES (%s, %s)", customer_rows)

    print(f"Seeding {N_PRODUCTS} products...")
    product_rows = [
        (fake.word().capitalize() + " " + fake.word().capitalize(),
         random.choice(CATEGORIES),
         round(random.uniform(5, 500), 2))
        for _ in range(N_PRODUCTS)
    ]
    cur.executemany("INSERT INTO products (name, category, price) VALUES (%s, %s, %s)", product_rows)

    print("Seeding inventory for each product...")
    cur.execute("SELECT id FROM products")
    product_ids = [r[0] for r in cur.fetchall()]
    inventory_rows = [(pid, random.randint(0, 500)) for pid in product_ids]
    cur.executemany("INSERT INTO inventory (product_id, quantity) VALUES (%s, %s)", inventory_rows)

    cur.close()
    conn.close()
    print("Seed complete.")


if __name__ == "__main__":
    main()