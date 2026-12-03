import csv
from src.validation.data_quality import validate_orders


def test_valid_dataset_passes(tmp_path):
    path = tmp_path / "orders.csv"
    headers = ["order_id", "customer_id", "order_date", "product", "quantity", "unit_price", "order_total"]
    row = ["O1", "C1", "2026-01-01", "Mouse", "2", "10.0", "20.0"]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(headers)
        writer.writerow(row)
    result = validate_orders(str(path))
    assert result["passed"] is True
    assert result["records_checked"] == 1


def test_duplicate_order_ids_fail(tmp_path):
    path = tmp_path / "orders.csv"
    headers = ["order_id", "customer_id", "order_date", "product", "quantity", "unit_price", "order_total"]
    row = ["O1", "C1", "2026-01-01", "Mouse", "2", "10.0", "20.0"]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(headers)
        writer.writerow(row)
        writer.writerow(row)
    result = validate_orders(str(path))
    assert result["passed"] is False
    assert result["duplicate_records"] == 1
