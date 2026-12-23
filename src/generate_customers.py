import random
from datetime import datetime, timedelta

from faker import Faker

from common import write_csv

fake = Faker("en_IN")
Faker.seed(42)

random.seed(42)

CUSTOMER_COUNT = 1000


def generate_customers():

    def records():

        for customer_id in range(
            1,
            CUSTOMER_COUNT + 1
        ):

            created_at = (
                datetime.now()
                - timedelta(days=random.randint(1, 730))
            )

            yield {
                "customer_id": customer_id,
                "first_name": fake.first_name(),
                "last_name": fake.last_name(),
                "email": f"customer{customer_id}@example.com",
                "gender": random.choice(
                    ["Male", "Female", "Other"]
                ),
                "city": fake.city(),
                "state": fake.state(),
                "created_at": created_at.isoformat()
            }

    write_csv(
        "customers.csv",
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "gender",
            "city",
            "state",
            "created_at"
        ],
        records()
    )


if __name__ == "__main__":
    generate_customers()
