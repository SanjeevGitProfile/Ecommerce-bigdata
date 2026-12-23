
import csv
import random

from datetime import datetime, timedelta

from common import RAW_DATA_DIR, write_csv

random.seed(42)


def generate_payments():

    # Calculate total amount for each order
    order_totals = {}

    with open(
        RAW_DATA_DIR / "order_items.csv",
        "r",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            order_id = int(row["order_id"])

            quantity = int(row["quantity"])
            unit_price = float(row["unit_price"])

            amount = quantity * unit_price

            order_totals[order_id] = (
                order_totals.get(order_id, 0) + amount
            )

    # Read order information
    orders = {}

    with open(
        RAW_DATA_DIR / "orders.csv",
        "r",
        encoding="utf-8"
    ) as file:

        for row in csv.DictReader(file):

            orders[int(row["order_id"])] = row

    payment_methods = [
        "UPI",
        "Credit Card",
        "Debit Card",
        "Net Banking",
        "Cash on Delivery"
    ]

    def records():

        for payment_id, order_id in enumerate(
            order_totals.keys(),
            start=1
        ):

            order = orders[order_id]

            order_date = datetime.fromisoformat(
                order["order_date"]
            )

            payment_status = random.choices(
                ["success", "failed", "pending"],
                weights=[90, 7, 3]
            )[0]

            if order["order_status"] == "cancelled":
                payment_status = "refunded"

            yield {
                "payment_id": payment_id,
                "order_id": order_id,
                "amount": round(
                    order_totals[order_id],
                    2
                ),
                "payment_method": random.choice(
                    payment_methods
                ),
                "payment_status": payment_status,
                "payment_date": (
                    order_date
                    + timedelta(minutes=random.randint(1, 60))
                ).isoformat()
            }

    write_csv(
        "payments.csv",
        [
            "payment_id",
            "order_id",
            "amount",
            "payment_method",
            "payment_status",
            "payment_date"
        ],
        records()
    )


if __name__ == "__main__":
    generate_payments()
