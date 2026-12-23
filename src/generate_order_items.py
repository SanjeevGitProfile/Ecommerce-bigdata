
import csv
import random

from common import RAW_DATA_DIR, write_csv

random.seed(42)


def generate_order_items():

    # Load product IDs and their prices
    product_prices = {}

    with open(
        RAW_DATA_DIR / "products.csv",
        "r",
        encoding="utf-8"
    ) as file:

        for row in csv.DictReader(file):
            product_prices[int(row["product_id"])] = float(
                row["price"]
            )

    # Load order IDs
    with open(
        RAW_DATA_DIR / "orders.csv",
        "r",
        encoding="utf-8"
    ) as file:

        order_ids = [
            int(row["order_id"])
            for row in csv.DictReader(file)
        ]

    product_ids = list(product_prices.keys())

    def records():

        item_id = 1

        for order_id in order_ids:

            # Each order contains 2-4 different products
            item_count = random.randint(2, 4)

            selected_products = random.sample(
                product_ids,
                item_count
            )

            for product_id in selected_products:

                quantity = random.randint(1, 4)

                yield {
                    "item_id": item_id,
                    "order_id": order_id,
                    "product_id": product_id,
                    "quantity": quantity,
                    "unit_price": product_prices[product_id]
                }

                item_id += 1

    write_csv(
        "order_items.csv",
        [
            "item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price"
        ],
        records()
    )


if __name__ == "__main__":
    generate_order_items()
