from pathlib import Path
import pytest

pyspark = pytest.importorskip("pyspark")
from src.processing.spark_processor import transform_orders


def test_spark_transform_writes_output(tmp_path):
    source = tmp_path / "source.csv"
    source.write_text(
        "order_id,customer_id,order_date,product,quantity,unit_price\n"
        "O1,C1,2026-01-01,wireless mouse,2,10.0\n",
        encoding="utf-8",
    )
    output = tmp_path / "processed.csv"
    result = transform_orders(str(source), str(output))
    assert result["records_out"] == 1
    assert output.exists()
    assert "order_total" in output.read_text(encoding="utf-8").splitlines()[0]
