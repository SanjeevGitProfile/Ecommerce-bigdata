
import csv
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)


def write_csv(filename, fieldnames, rows):
    """
    Write records to CSV incrementally.
    Does not require loading all records into memory.
    """
    filepath = RAW_DATA_DIR / filename

    with open(
        filepath,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(row)

    print(f"Generated: {filepath}")

    return filepath


def load_column(filename, column):
    """Read a single CSV column."""

    filepath = RAW_DATA_DIR / filename

    with open(
        filepath,
        "r",
        newline="",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)

        return [
            int(row[column])
            for row in reader
        ]
