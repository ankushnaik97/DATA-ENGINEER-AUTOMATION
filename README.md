# Data Engineering Automation Platform

A comprehensive platform that automates **every** data engineering task — ingestion, transformation, quality validation, schema management, pipeline orchestration, monitoring, alerting, and code generation.

## Features

### Data Ingestion
- **Database connectors**: PostgreSQL, MySQL, SQLite, MSSQL, Snowflake, BigQuery, Redshift
- **API ingestion**: REST APIs with pagination, authentication, and rate limiting
- **File ingestion**: CSV, JSON, Parquet, Excel, TSV, JSONL
- **Stream ingestion**: Kafka, Redis Streams
- **Cloud storage**: S3, GCS

### Pipeline Orchestration
- **DAG-based execution**: Define task dependencies as a directed acyclic graph
- **Parallel execution**: Tasks in the same DAG layer run concurrently
- **Retry logic**: Configurable retries with exponential backoff
- **Cron scheduling**: Schedule pipelines with cron expressions
- **Execution tracking**: Full audit trail of every run and task

### Data Transformation
- **20+ built-in transforms**: filter, select, join, aggregate, pivot, window functions, etc.
- **SQL transforms**: Write SQL transformations powered by DuckDB
- **String operations**: lower, upper, strip, regex extract, split
- **Date operations**: extract year/month/day, date diff, formatting
- **Window functions**: rolling mean/sum, lag, lead, rank, cumulative sum
- **Custom Python**: Execute custom transformation code

### Data Quality & Profiling
- **Validation rules**: not_null, unique, range, regex, referential, freshness, schema_match, statistical
- **Automated profiling**: Generate statistical profiles of any dataset
- **Auto-rule generation**: Automatically suggest quality rules from data profiles
- **Drift detection**: Compare profiles over time to detect data drift

### Schema Management
- **Auto-detection**: Detect schemas from any data source
- **Version tracking**: Track schema changes over time
- **Migration generation**: Auto-generate ALTER TABLE migration SQL
- **Schema comparison**: Diff any two schema versions

### Data Catalog
- **Auto-discovery**: Sync all tables and metadata from connections
- **Lineage tracking**: Track upstream/downstream dependencies
- **Tagging**: Organize with tags and descriptions

### Monitoring & Alerting
- **Dashboard**: Real-time overview of pipeline health
- **Metrics**: Prometheus-compatible metrics endpoint
- **Alerts**: Email, Slack, webhook notifications
- **Audit trail**: Complete history of runs, failures, and alerts

### Code Generation
- **Pipeline configs**: Generate pipeline YAML/Python
- **ETL scripts**: Full extract-transform-load scripts
- **Quality checks**: Auto-generate validation scripts
- **dbt models**: Generate dbt SQL models
- **Airflow DAGs**: Generate Apache Airflow DAGs
- **CREATE TABLE**: Generate DDL from detected schemas

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
cp .env.example .env
# Edit .env with your settings
```

### 3. Start the Server

```bash
# Development mode with auto-reload
python cli.py serve --reload

# Or directly with uvicorn
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

### 4. Open the Dashboard

Navigate to `http://localhost:8000` for the web dashboard, or `http://localhost:8000/docs` for the interactive API docs.

## Docker

```bash
docker-compose up -d
```

## CLI Usage

```bash
# Start server
python cli.py serve

# Initialize database
python cli.py init-db

# Run a pipeline
python cli.py run-pipeline 1

# List pipelines
python cli.py list-pipelines
```

## API Examples

### Create a Connection

```bash
curl -X POST http://localhost:8000/api/v1/connections/ \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my_postgres",
    "connection_type": "postgresql",
    "host": "localhost",
    "port": 5432,
    "database": "mydb",
    "username": "user",
    "password": "pass"
  }'
```

### Create a Pipeline

```bash
curl -X POST http://localhost:8000/api/v1/pipelines/ \
  -H "Content-Type: application/json" \
  -d '{
    "name": "daily_etl",
    "description": "Daily ETL pipeline",
    "schedule_cron": "0 6 * * *",
    "tasks": [
      {
        "name": "extract",
        "task_type": "ingest",
        "task_config": {"extract": {"table": "raw_events"}},
        "source_connection_id": 1
      },
      {
        "name": "transform",
        "task_type": "transform",
        "task_config": {
          "input_from": "extract",
          "transformations": [
            {"type": "filter_rows", "params": {"condition": "status != 'deleted'"}},
            {"type": "deduplicate", "params": {"subset": ["event_id"]}},
            {"type": "fill_nulls", "params": {"strategy": "drop"}}
          ]
        },
        "depends_on": ["extract"]
      },
      {
        "name": "quality_check",
        "task_type": "quality_check",
        "task_config": {
          "input_from": "transform",
          "rules": [
            {"type": "not_null", "column": "event_id"},
            {"type": "row_count", "min": 100}
          ]
        },
        "depends_on": ["transform"]
      },
      {
        "name": "load",
        "task_type": "export",
        "task_config": {"input_from": "transform", "load": {"target_table": "clean_events"}},
        "depends_on": ["quality_check"],
        "target_connection_id": 2
      }
    ]
  }'
```

### Run a Pipeline

```bash
curl -X POST http://localhost:8000/api/v1/pipelines/1/run
```

### Profile a Dataset

```bash
curl -X POST http://localhost:8000/api/v1/quality/profile-upload \
  -F "file=@data.csv"
```

### Generate Code

```bash
curl -X POST http://localhost:8000/api/v1/codegen/generate \
  -H "Content-Type: application/json" \
  -d '{
    "template_type": "airflow_dag",
    "params": {
      "name": "my_dag",
      "schedule": "@daily",
      "tasks": [
        {"name": "extract", "depends_on": []},
        {"name": "transform", "depends_on": ["extract"]},
        {"name": "load", "depends_on": ["transform"]}
      ]
    },
    "output_format": "python"
  }'
```

## Project Structure

```
data-automation/
├── app/
│   ├── main.py                          # FastAPI application
│   ├── api/routes/                      # API endpoints
│   │   ├── connections.py               # Data source management
│   │   ├── pipelines.py                 # Pipeline CRUD + execution
│   │   ├── transformations.py           # Transform engine API
│   │   ├── data_quality.py              # Quality rules + profiling
│   │   ├── schema_catalog.py            # Schema + catalog management
│   │   ├── schedules.py                 # Cron scheduling
│   │   ├── monitoring.py                # Dashboard + alerts
│   │   └── codegen.py                   # Code generation
│   ├── core/                            # Database, security, exceptions
│   ├── models/                          # SQLAlchemy ORM models
│   ├── schemas/                         # Pydantic request/response models
│   └── services/
│       ├── ingestion/                   # Data source connectors
│       ├── transformation/              # Transformation engine (20+ transforms)
│       ├── pipeline/                    # DAG engine, executor, scheduler
│       ├── quality/                     # Validator, profiler
│       ├── schema/                      # Schema detector, migration generator
│       ├── monitoring/                  # Tracker, alerting
│       └── codegen/                     # Code generation templates
├── frontend/
│   └── index.html                       # Single-page dashboard
├── tests/                               # Test suite
├── config/                              # Settings
├── cli.py                               # CLI interface
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## Running Tests

```bash
pytest tests/ -v
```

## Tech Stack

- **Backend**: Python 3.12, FastAPI, SQLAlchemy 2.0 (async)
- **Database**: SQLite (default), PostgreSQL/MySQL supported
- **Data Processing**: Pandas, DuckDB, PyArrow
- **Scheduling**: APScheduler
- **Frontend**: Vanilla HTML/CSS/JS (zero dependencies)
- **Deployment**: Docker, Docker Compose
