"""Reusable data-quality checks for transformed order records."""

import csv
from collections import Counter
from pathlib import Path


REQUIRED_COLUMNS = {
    "order_id", "customer_id", "order_date", "product",
    "quantity", "unit_price", "order_total",
}


def validate_orders(csv_path: str) -> dict:
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(path)

    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        columns = set(reader.fieldnames or [])
        missing_columns = sorted(REQUIRED_COLUMNS - columns)
        rows = list(reader)

    null_counts = {column: 0 for column in sorted(REQUIRED_COLUMNS)}
    invalid_records = []
    order_ids = []

    for index, row in enumerate(rows, start=2):
        for column in REQUIRED_COLUMNS:
            if row.get(column) is None or str(row.get(column)).strip() == "":
                null_counts[column] += 1

        order_id = (row.get("order_id") or "").strip()
        if order_id:
            order_ids.append(order_id)

        errors = []
        try:
            quantity = int(row.get("quantity", ""))
            if quantity <= 0:
                errors.append("quantity_must_be_positive")
        except (TypeError, ValueError):
            errors.append("quantity_not_integer")

        try:
            unit_price = float(row.get("unit_price", ""))
            if unit_price < 0:
                errors.append("unit_price_must_not_be_negative")
        except (TypeError, ValueError):
            errors.append("unit_price_not_numeric")

        if not order_id:
            errors.append("missing_order_id")
        if errors:
            invalid_records.append({"row": index, "errors": errors})

    counts = Counter(order_ids)
    duplicate_ids = sorted(key for key, count in counts.items() if count > 1)
    null_total = sum(null_counts.values())
    passed = not missing_columns and null_total == 0 and not duplicate_ids and not invalid_records

    return {
        "status": "passed" if passed else "failed",
        "records_checked": len(rows),
        "missing_columns": missing_columns,
        "null_counts": null_counts,
        "null_values_total": null_total,
        "duplicate_order_ids": duplicate_ids,
        "duplicate_records": sum(count - 1 for count in counts.values() if count > 1),
        "invalid_records_count": len(invalid_records),
        "invalid_records_sample": invalid_records[:20],
        "passed": passed,
    }
