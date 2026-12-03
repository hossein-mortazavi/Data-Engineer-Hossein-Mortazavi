"""PySpark transformations for the sample orders dataset."""

from pathlib import Path
from pyspark.sql import SparkSession, functions as F


def transform_orders(input_path: str, output_path: str) -> dict:
    """Normalize source fields and calculate order totals using Spark."""
    input_file = Path(input_path)
    output_file = Path(output_path)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("portfolio-orders-transform")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(str(input_file))
        transformed = (
            df.withColumn("order_id", F.trim(F.col("order_id").cast("string")))
            .withColumn("customer_id", F.trim(F.col("customer_id").cast("string")))
            .withColumn("order_date", F.to_date("order_date"))
            .withColumn("product", F.trim(F.col("product")))
            .withColumn("quantity", F.col("quantity").cast("integer"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
            .withColumn("order_total", F.round(F.col("quantity") * F.col("unit_price"), 2))
            .withColumn("product", F.initcap(F.col("product")))
        )
        count = transformed.count()
        # Single CSV part makes the local hand-off to validation and PostgreSQL simple.
        (
            transformed.coalesce(1)
            .write.mode("overwrite")
            .option("header", True)
            .option("dateFormat", "yyyy-MM-dd")
            .csv(str(output_file) + "_dir")
        )
        part_files = list((Path(str(output_file) + "_dir")).glob("part-*.csv"))
        if not part_files:
            raise RuntimeError("Spark did not produce a CSV part file.")
        import shutil
        shutil.copyfile(part_files[0], output_file)
        return {"records_out": count, "output_path": str(output_file)}
    finally:
        spark.stop()
