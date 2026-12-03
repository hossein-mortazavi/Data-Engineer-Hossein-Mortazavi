# Data Engineer

An end to end data engineering project built with Python, SQL, Apache Spark, PySpark, Apache Airflow, dbt, PostgreSQL, and Docker.

This project demonstrates how to build, automate, validate, and monitor a data pipeline, from raw data ingestion to analytical data modeling and reporting.

## Project Overview

The pipeline processes order data through automated ETL/ELT workflows, applies data quality validation, performs distributed data processing with Spark, and loads validated records into a PostgreSQL data warehouse.

Apache Airflow orchestrates the workflow, while dbt transforms warehouse data into analytical models.

## Architecture


## Architecture

```mermaid
flowchart TD

    A["SOURCE<br/>CSV files / API"]
    B["AIRFLOW<br/>DAG orchestration"]
    C["PYSPARK<br/>Clean + transform"]
    D["DATA QUALITY<br/>Nulls / duplicates / schema"]

    E[("POSTGRESQL<br/>Validated raw table")]
    F["DBT<br/>Staging + fact models"]
    G["REPORTING<br/>JSON metrics + HTML dashboards"]

    A --> B
    B --> C
    C --> D
    D -->|Valid data| E
    E --> F
    F --> G

    D -.-> H["Quality gate blocks invalid data before warehouse loading"]

    B -.-> I["Airflow coordinates each task; execution metadata feeds generated reports"]

    classDef source fill:#ffffff,stroke:#94a9c5,color:#172442,stroke-width:2px
    classDef airflow fill:#eaf1ff,stroke:#608bd2,color:#172442,stroke-width:2px
    classDef spark fill:#ffffff,stroke:#94a9c5,color:#172442,stroke-width:2px
    classDef quality fill:#fff4e7,stroke:#e6a044,color:#172442,stroke-width:2px
    classDef postgres fill:#e9f6ef,stroke:#69ad87,color:#172442,stroke-width:2px
    classDef dbt fill:#f1edff,stroke:#9b82d2,color:#172442,stroke-width:2px
    classDef reporting fill:#eaf1ff,stroke:#608bd2,color:#172442,stroke-width:2px

    class A source
    class B airflow
    class C spark
    class D quality
    class E postgres
    class F dbt
    class G reporting
```

### Pipeline Workflow

1. **Data Ingestion:** Extract data from CSV sources.
2. **Data Processing:** Clean, transform, and prepare data using Python and PySpark.
3. **Data Validation:** Detect missing values, duplicates, invalid records, and schema issues.
4. **Workflow Orchestration:** Automate pipeline execution using Apache Airflow.
5. **Data Loading:** Load validated records into PostgreSQL.
6. **Data Modeling:** Build staging and analytical models using dbt and SQL.
7. **Monitoring & Reporting:** Generate pipeline metrics, performance reports, and data quality dashboards.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Data Processing | Apache Spark, PySpark |
| Orchestration | Apache Airflow |
| Data Transformation | dbt |
| Database | PostgreSQL |
| Data Engineering | ETL, ELT, Data Pipelines |
| Containerization | Docker, Docker Compose |
| Testing | Pytest |
| Code Quality | Ruff |
| CI/CD | GitHub Actions |
| Reporting | JSON, HTML |

## Project Structure

```text
End-to-End-Data-Engineering-Platform/
│
├── airflow/
│   └── dags/
│       └── etl_pipeline.py
│
├── src/
│   ├── processing/
│   │   └── spark_processor.py
│   ├── validation/
│   │   └── data_quality.py
│   └── tasks.py
│
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── dbt_project.yml
│   └── profiles.yml
│
├── data/
│   ├── raw/
│   └── processed/
│
├── reports/
│   ├── metrics.json
│   ├── data_quality_report.json
│   ├── pipeline_report.json
│   ├── performance_report.json
│   └── visualizations/
│       ├── architecture.png
│       ├── pipeline_dashboard.html
│       └── data_quality.html
│
├── tests/
│   ├── test_data_quality.py
│   └── test_spark_processor.py
│
├── docs/
│   └── architecture.md
│
├── docker/
│   └── init-db.sql
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Key Features

### 1. Automated ETL Pipeline

- Automated data extraction.
- Data transformation using Python and PySpark.
- Data loading into PostgreSQL.
- Workflow orchestration with Apache Airflow.
- Automated pipeline execution and task dependencies.

### 2. Distributed Data Processing

- PySpark-based data transformation.
- Data type conversion and normalization.
- Data aggregation and calculated fields.
- Scalable processing architecture.

### 3. Data Quality & Validation

The validation module checks:

- Missing and NULL values.
- Duplicate order IDs.
- Missing required columns.
- Invalid data types.
- Negative quantities and prices.
- Invalid records and schema issues.

Invalid datasets are blocked before warehouse loading.

### 4. Data Modeling with dbt

- Staging models.
- Analytical fact tables.
- SQL transformations.
- Unique and NOT NULL tests.
- Modular and maintainable data models.

### 5. Monitoring & Reporting

The project generates four JSON reports:

| Report | Description |
|---|---|
| `metrics.json` | Extracted, transformed, and loaded records |
| `data_quality_report.json` | Missing values, duplicates, and invalid records |
| `pipeline_report.json` | Pipeline execution status |
| `performance_report.json` | Processing duration and throughput |

HTML dashboards:

- `pipeline_dashboard.html`
- `data_quality.html`

### 6. Docker & Automation

- Containerized local environment.
- PostgreSQL database service.
- Airflow webserver and scheduler.
- Automated testing with GitHub Actions.
- Code quality checks using Ruff.

## Installation & Execution

### Requirements

- Docker Desktop or Docker Engine
- Docker Compose
- Git

### Step 1. Clone Repository

```bash
git clone https://github.com/YOUR_USERNAME/End-to-End-Data-Engineering-Platform.git

cd End-to-End-Data-Engineering-Platform
```

### Step 2. Configure Environment

Create your local environment file:

```bash
cp .env.example .env
```

Update the database credentials if needed.

### Step 3. Build Docker Images

```bash
docker compose build
```

### Step 4. Initialize Airflow

```bash
docker compose up airflow-init
```

### Step 5. Start Services

```bash
docker compose up -d
```

### Step 6. Access Airflow

Open:

http://localhost:8080

Default local credentials:

```text
Username: airflow
Password: airflow
```

Enable the following DAG:

```text
end_to_end_data_pipeline
```

Trigger the DAG to execute the pipeline.

### Step 7. View Reports

After a successful execution, generated reports are available in:

```text
reports/
reports/visualizations/
```

Open the HTML dashboards in your browser to inspect pipeline execution and data quality results.

## Testing

Run the automated tests:

```bash
python -m pytest -v
```

Run code quality checks:

```bash
ruff check .
```

## Data Source

The initial project uses synthetic e-commerce order data.

The dataset includes:

- Order IDs
- Customer IDs
- Order dates
- Product names
- Quantities
- Unit prices

Synthetic data is used to demonstrate ingestion, transformation, validation, and analytical modeling without exposing private customer information.

## Future Improvements

- Kafka-based real-time data ingestion.
- AWS S3 integration.
- Azure Blob Storage integration.
- Google Cloud Storage integration.
- Snowflake and BigQuery warehouse connectors.
- Advanced pipeline monitoring and alerting.
- Incremental data processing.
- Data drift detection.
- Large-scale Spark processing.

## Project Status

**Initial implementation – under development.**

The repository provides the initial pipeline implementation and supporting infrastructure. Full Docker execution, integration testing, and performance benchmarking should be verified before considering the project production-ready.

---

**Developed as a Data Engineering & Python Engineering Portfolio Project.**
