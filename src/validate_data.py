
import csv
from common import RAW_DATA_DIR


def read_csv(filename):
    with open(
        RAW_DATA_DIR / filename,
        "r",
        encoding="utf-8"
    ) as file:
        return list(csv.DictReader(file))


customers = read_csv("customers.csv")
products = read_csv("products.csv")
orders = read_csv("orders.csv")
items = read_csv("order_items.csv")
payments = read_csv("payments.csv")

customer_ids = {
    int(row["customer_id"]) for row in customers
}

product_ids = {
    int(row["product_id"]) for row in products
}

order_ids = {
    int(row["order_id"]) for row in orders
}

checks = {
    "Unique customer IDs": len(customer_ids) == len(customers),
    "Unique product IDs": len(product_ids) == len(products),
    "Unique order IDs": len(order_ids) == len(orders),

    "Valid order customers": all(
        int(row["customer_id"]) in customer_ids
        for row in orders
    ),

    "Valid order items": all(
        int(row["order_id"]) in order_ids
        and int(row["product_id"]) in product_ids
        for row in items
    ),

    "Valid payment orders": all(
        int(row["order_id"]) in order_ids
        for row in payments
    )
}

for name, passed in checks.items():
    print(f"{'PASS' if passed else 'FAIL'}: {name}")

if not all(checks.values()):
    raise ValueError("Data quality validation failed!")

print("\nAll data quality checks passed!")
