
import random
from datetime import datetime, timedelta

from common import write_csv, load_column

ORDER_COUNT = 10000

STATUSES = [
    "delivered",
    "shipped",
    "processing",
    "cancelled"
]


def generate_orders():

    customer_ids = load_column(
        "customers.csv",
        "customer_id"
    )

    random.seed(42)

    def records():

        for order_id in range(
            1,
            ORDER_COUNT + 1
        ):

            order_date = (
                datetime.now()
                - timedelta(
                    days=random.randint(0, 365),
                    hours=random.randint(0, 23)
                )
            )

            yield {
                "order_id": order_id,
                "customer_id": random.choice(customer_ids),
                "order_date": order_date.isoformat(),
                "order_status": random.choices(
                    STATUSES,
                    weights=[65, 15, 15, 5]
                )[0]
            }

    write_csv(
        "orders.csv",
        [
            "order_id",
            "customer_id",
            "order_date",
            "order_status"
        ],
        records()
    )


if __name__ == "__main__":
    generate_orders()
