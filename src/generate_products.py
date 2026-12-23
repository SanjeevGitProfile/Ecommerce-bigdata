
import random

from faker import Faker

from common import write_csv

fake = Faker()
random.seed(42)

PRODUCT_COUNT = 500

CATEGORIES = [
    "Electronics",
    "Clothing",
    "Home & Kitchen",
    "Books",
    "Sports",
    "Beauty",
    "Accessories"
]


def generate_products():

    def records():

        for product_id in range(
            1,
            PRODUCT_COUNT + 1
        ):

            yield {
                "product_id": product_id,
                "product_name": fake.catch_phrase(),
                "category": random.choice(CATEGORIES),
                "price": round(
                    random.uniform(199, 100000),
                    2
                ),
                "stock": random.randint(0, 500),
                "created_at": fake.date_time_between(
                    start_date="-2y",
                    end_date="now"
                ).isoformat()
            }

    write_csv(
        "products.csv",
        [
            "product_id",
            "product_name",
            "category",
            "price",
            "stock",
            "created_at"
        ],
        records()
    )


if __name__ == "__main__":
    generate_products()
