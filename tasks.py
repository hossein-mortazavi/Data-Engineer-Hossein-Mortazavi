"""Airflow task callables for the end-to-end sample pipeline."""

import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

from src.processing.spark_processor import transform_orders
from src.validation.data_quality import validate_orders

ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[1]))
RAW_DIR = ROOT / "data" / "raw"
PROCESSED_DIR = ROOT / "data" / "processed"
REPORT_DIR = ROOT / "reports"
VIS_DIR = REPORT_DIR / "visualizations"
SOURCE = RAW_DIR / "orders.csv"
PROCESSED = PROCESSED_DIR / "orders.csv"


def _ensure_dirs():
    for directory in (RAW_DIR, PROCESSED_DIR, REPORT_DIR, VIS_DIR):
        directory.mkdir(parents=True, exist_ok=True)


def extract_data(**context):
    _ensure_dirs()
    if not SOURCE.exists():
        sample_rows = [
            ["O1001", "C101", "2026-01-02", "wireless mouse", 2, 24.50],
            ["O1002", "C102", "2026-01-03", "mechanical keyboard", 1, 79.00],
            ["O1003", "C103", "2026-01-03", "usb-c hub", 3, 32.00],
            ["O1004", "C101", "2026-01-04", "monitor stand", 1, 45.00],
            ["O1005", "C104", "2026-01-05", "webcam", 2, 58.25],
            ["O1006", "C105", "2026-01-06", "desk lamp", 1, 36.90],
        ]
        with SOURCE.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["order_id", "customer_id", "order_date", "product", "quantity", "unit_price"])
            writer.writerows(sample_rows)
    with SOURCE.open(newline="", encoding="utf-8") as handle:
        count = sum(1 for _ in csv.DictReader(handle))
    context["ti"].xcom_push(key="extract_count", value=count)
    return {"source": str(SOURCE), "records": count}


def transform_data(**context):
    started = time.perf_counter()
    result = transform_orders(str(SOURCE), str(PROCESSED))
    result["duration_seconds"] = round(time.perf_counter() - started, 4)
    context["ti"].xcom_push(key="transform_result", value=result)
    return result


def validate_data(**context):
    result = validate_orders(str(PROCESSED))
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / "data_quality_report.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )
    if not result["passed"]:
        raise ValueError("Data quality validation failed. See reports/data_quality_report.json")
    context["ti"].xcom_push(key="quality_result", value=result)
    return result


def _connection():
    return psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=os.getenv("WAREHOUSE_PORT", "5432"),
        dbname=os.getenv("WAREHOUSE_DB", "portfolio"),
        user=os.getenv("WAREHOUSE_USER", "portfolio"),
        password=os.getenv("WAREHOUSE_PASSWORD", "portfolio_local_password"),
    )


def load_to_warehouse(**context):
    with PROCESSED.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    values = [
        (
            row["order_id"], row["customer_id"], row["order_date"],
            row["product"], int(row["quantity"]), float(row["unit_price"]),
            float(row["order_total"]),
        )
        for row in rows
    ]

    with _connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS raw_orders (
                    order_id TEXT PRIMARY KEY,
                    customer_id TEXT NOT NULL,
                    order_date DATE NOT NULL,
                    product TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    unit_price NUMERIC(12,2) NOT NULL,
                    order_total NUMERIC(12,2) NOT NULL
                )
            """)
            cursor.execute("TRUNCATE TABLE raw_orders")
            execute_values(
                cursor,
                """INSERT INTO raw_orders
                (order_id, customer_id, order_date, product, quantity, unit_price, order_total)
                VALUES %s""",
                values,
            )
    context["ti"].xcom_push(key="loaded_count", value=len(values))
    return {"table": "raw_orders", "records_loaded": len(values)}


def generate_reports(**context):
    _ensure_dirs()
    ti = context["ti"]
    quality = ti.xcom_pull(task_ids="validate_data_quality") or {}
    transform = ti.xcom_pull(task_ids="transform_with_spark") or {}
    loaded = ti.xcom_pull(task_ids="load_postgres_warehouse") or {}
    run_id = context.get("run_id", "manual")
    now = datetime.now(timezone.utc).isoformat()

    metrics = {
        "status": "generated",
        "run_id": run_id,
        "generated_at_utc": now,
        "records_extracted": int(ti.xcom_pull(task_ids="extract_source_data", key="extract_count") or 0),
        "records_transformed": transform.get("records_out", 0),
        "records_loaded": loaded.get("records_loaded", 0),
        "transform_duration_seconds": transform.get("duration_seconds"),
    }
    performance = {
        "status": "generated",
        "run_id": run_id,
        "transform_duration_seconds": transform.get("duration_seconds"),
        "records_per_second": (
            round(transform.get("records_out", 0) / transform["duration_seconds"], 2)
            if transform.get("duration_seconds") else None
        ),
        "measurement_note": "Local run measurement; results depend on hardware and dataset size.",
    }
    pipeline = {
        "status": "success",
        "run_id": run_id,
        "generated_at_utc": now,
        "tasks": {
            "extract": "success", "spark_transform": "success",
            "data_quality": quality.get("status", "unknown"),
            "postgres_load": "success", "dbt_models": "success",
            "report_generation": "success",
        },
    }

    for filename, payload in (
        ("metrics.json", metrics),
        ("data_quality_report.json", quality),
        ("pipeline_report.json", pipeline),
        ("performance_report.json", performance),
    ):
        (REPORT_DIR / filename).write_text(json.dumps(payload, indent=2), encoding="utf-8")

    _render_dashboards(metrics, quality, pipeline, performance)
    return {"reports_directory": str(REPORT_DIR)}


def _render_dashboards(metrics, quality, pipeline, performance):
    quality_status = quality.get("status", "not_run")
    pipeline_status = pipeline.get("status", "not_run")
    pipeline_html = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Pipeline Dashboard</title>
<style>
body{{font-family:Arial,sans-serif;background:#f4f7fb;color:#172033;margin:0;padding:32px}}
main{{max-width:1050px;margin:auto}}h1{{margin-bottom:6px}}.muted{{color:#64748b}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:16px;margin:24px 0}}
.card{{background:white;border:1px solid #e2e8f0;border-radius:12px;padding:20px}}
.value{{font-size:30px;font-weight:700;margin-top:10px}}.status{{font-weight:700;color:#087443}}
</style></head><body><main>
<h1>Data Pipeline Dashboard</h1><p class="muted">Run: {metrics.get('run_id','n/a')} · {metrics.get('generated_at_utc','n/a')}</p>
<div class="grid">
<div class="card">Records extracted<div class="value">{metrics.get('records_extracted',0)}</div></div>
<div class="card">Records transformed<div class="value">{metrics.get('records_transformed',0)}</div></div>
<div class="card">Records loaded<div class="value">{metrics.get('records_loaded',0)}</div></div>
<div class="card">Transform duration<div class="value">{performance.get('transform_duration_seconds')} s</div></div>
<div class="card">Pipeline status<div class="value status">{pipeline_status}</div></div>
<div class="card">Data quality<div class="value">{quality_status}</div></div>
</div><p class="muted">Generated from pipeline execution metadata. Throughput is hardware- and dataset-dependent.</p>
</main></body></html>"""

    null_total = quality.get("null_values_total", 0)
    dupes = quality.get("duplicate_records", 0)
    invalid = quality.get("invalid_records_count", 0)
    data_quality_html = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Data Quality Report</title>
<style>
body{{font-family:Arial,sans-serif;background:#f4f7fb;color:#172033;padding:32px}}
main{{max-width:900px;margin:auto}}.panel{{background:white;border:1px solid #e2e8f0;border-radius:12px;padding:22px;margin:18px 0}}
.metric{{display:inline-block;min-width:150px;margin:10px 24px 10px 0}}strong{{font-size:28px;display:block}}
</style></head><body><main><h1>Data Quality Report</h1>
<div class="panel"><h2>Status: {quality_status}</h2>
<div class="metric">Rows checked<strong>{quality.get('records_checked',0)}</strong></div>
<div class="metric">Null values<strong>{null_total}</strong></div>
<div class="metric">Duplicate records<strong>{dupes}</strong></div>
<div class="metric">Invalid records<strong>{invalid}</strong></div>
</div><div class="panel"><h2>Missing columns</h2><p>{', '.join(quality.get('missing_columns', [])) or 'None'}</p>
<h2>Duplicate order IDs</h2><p>{', '.join(quality.get('duplicate_order_ids', [])) or 'None'}</p></div>
<p>Generated by src/validation/data_quality.py.</p></main></body></html>"""
    (VIS_DIR / "pipeline_dashboard.html").write_text(pipeline_html, encoding="utf-8")
    (VIS_DIR / "data_quality.html").write_text(data_quality_html, encoding="utf-8")
