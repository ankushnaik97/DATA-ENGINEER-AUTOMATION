"""Code generator - auto-generate pipeline code, SQL, configs from templates."""

from __future__ import annotations

from typing import Any

from jinja2 import Environment, BaseLoader
from loguru import logger


class CodeGenerator:
    """Generate boilerplate code for data engineering tasks."""

    def __init__(self):
        self.jinja_env = Environment(loader=BaseLoader(), autoescape=True)

    async def generate(self, template_type: str, params: dict[str, Any], output_format: str = "python") -> str:
        """Generate code from a template type and parameters."""
        generators = {
            "pipeline": self._gen_pipeline,
            "ingestion": self._gen_ingestion,
            "transformation": self._gen_transformation,
            "quality_check": self._gen_quality_check,
            "create_table": self._gen_create_table,
            "etl_script": self._gen_etl_script,
            "dbt_model": self._gen_dbt_model,
            "airflow_dag": self._gen_airflow_dag,
        }

        generator = generators.get(template_type)
        if not generator:
            raise ValueError(f"Unknown template type: {template_type}. Available: {list(generators.keys())}")

        return await generator(params, output_format)

    async def _gen_pipeline(self, params: dict, fmt: str) -> str:
        name = params.get("name", "my_pipeline")
        tasks = params.get("tasks", [])
        schedule = params.get("schedule", "0 * * * *")

        if fmt == "yaml":
            task_yaml = ""
            for t in tasks:
                deps = f"\n    depends_on: {t.get('depends_on', [])}" if t.get('depends_on') else ""
                task_yaml += f"""
  - name: {t.get('name', 'task')}
    type: {t.get('type', 'ingest')}
    config:
      source: {t.get('source', '')}
      target: {t.get('target', '')}{deps}
"""
            return f"""# Pipeline: {name}
name: {name}
schedule: "{schedule}"
max_retries: 3
tasks:{task_yaml}
"""
        else:
            task_code = ""
            for t in tasks:
                task_code += f"""
    {{
        "name": "{t.get('name', 'task')}",
        "task_type": "{t.get('type', 'ingest')}",
        "task_config": {t.get('config', {})},
        "depends_on": {t.get('depends_on', [])},
    }},"""

            return f'''"""Auto-generated pipeline: {name}"""
import asyncio
from app.services.pipeline.executor import PipelineExecutor

PIPELINE_CONFIG = {{
    "name": "{name}",
    "schedule_cron": "{schedule}",
    "tasks": [{task_code}
    ]
}}

async def run():
    executor = PipelineExecutor()
    # Register and run pipeline via API
    print(f"Pipeline \\'{name}\\' ready to execute")

if __name__ == "__main__":
    asyncio.run(run())
'''

    async def _gen_ingestion(self, params: dict, fmt: str) -> str:
        source_type = params.get("source_type", "database")
        source = params.get("source", "")
        target = params.get("target", "")

        return f'''"""Auto-generated ingestion script"""
import asyncio
from app.services.ingestion.factory import create_ingestor
from app.models.connection import ConnectionType

async def ingest():
    # Source
    source = create_ingestor(
        ConnectionType("{source_type}"),
        connection_string="{source}",
    )

    # Test connection
    assert await source.test_connection(), "Source connection failed"

    # Extract data
    df = await source.extract(table="{params.get('table', 'source_table')}")
    print(f"Extracted {{len(df)}} rows")

    # Load to target
    target = create_ingestor(
        ConnectionType("{params.get('target_type', 'local_file')}"),
        connection_string="{target}",
    )
    result = await target.load(df, target_table="{params.get('target_table', 'output')}")
    print(f"Loaded {{result.rows_ingested}} rows")

if __name__ == "__main__":
    asyncio.run(ingest())
'''

    async def _gen_transformation(self, params: dict, fmt: str) -> str:
        transforms = params.get("transformations", [])

        transform_list = ""
        for t in transforms:
            transform_list += f"""
    {{"type": "{t.get('type', 'filter_rows')}", "params": {t.get('params', {})}}},"""

        return f'''"""Auto-generated transformation script"""
import asyncio
import pandas as pd
from app.services.transformation.engine import TransformationEngine

TRANSFORMATIONS = [{transform_list}
]

async def transform():
    engine = TransformationEngine()

    # Load your data
    df = pd.read_csv("{params.get('input_file', 'input.csv')}")
    print(f"Input: {{len(df)}} rows, {{len(df.columns)}} columns")

    # Apply transformations
    result = await engine.apply_transformations(df, TRANSFORMATIONS)
    print(f"Output: {{len(result)}} rows, {{len(result.columns)}} columns")

    # Save result
    result.to_parquet("{params.get('output_file', 'output.parquet')}", index=False)

if __name__ == "__main__":
    asyncio.run(transform())
'''

    async def _gen_quality_check(self, params: dict, fmt: str) -> str:
        table = params.get("table", "my_table")
        columns = params.get("columns", [])

        rules = ""
        for col in columns:
            rules += f"""
    {{"type": "not_null", "column": "{col}", "name": "{col}_not_null"}},
    {{"type": "unique", "column": "{col}", "name": "{col}_unique"}},"""

        return f'''"""Auto-generated data quality checks for {table}"""
import asyncio
import pandas as pd
from app.services.quality.validator import DataQualityValidator

RULES = [{rules}
]

async def check_quality():
    validator = DataQualityValidator()
    df = pd.read_csv("{params.get('file', 'data.csv')}")

    results = await validator.validate_dataframe(df, RULES)

    passed = sum(1 for r in results if r["passed"])
    failed = sum(1 for r in results if not r["passed"])

    print(f"Quality Check Results: {{passed}} passed, {{failed}} failed")
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        print(f"  [{{status}}] {{r['rule']}}: {{r['message']}}")

if __name__ == "__main__":
    asyncio.run(check_quality())
'''

    async def _gen_create_table(self, params: dict, fmt: str) -> str:
        from app.services.schema.detector import SchemaDetector
        detector = SchemaDetector()
        schema = params.get("schema", {"table_name": "table", "columns": []})
        return await detector.generate_create_table_sql(schema, dialect=params.get("dialect", "postgresql"))

    async def _gen_etl_script(self, params: dict, fmt: str) -> str:
        return f'''"""Auto-generated ETL script"""
import asyncio
import pandas as pd
from app.services.ingestion.factory import create_ingestor
from app.services.transformation.engine import TransformationEngine
from app.services.quality.validator import DataQualityValidator
from app.models.connection import ConnectionType

async def etl():
    # ── EXTRACT ──
    source = create_ingestor(
        ConnectionType("{params.get('source_type', 'postgresql')}"),
        connection_string="{params.get('source_connection', '')}",
    )
    df = await source.extract(query="{params.get('extract_query', 'SELECT * FROM source_table')}")
    print(f"Extracted {{len(df)}} rows")

    # ── TRANSFORM ──
    engine = TransformationEngine()
    transformations = {params.get('transformations', [])}
    df = await engine.apply_transformations(df, transformations)
    print(f"Transformed: {{len(df)}} rows")

    # ── QUALITY CHECK ──
    validator = DataQualityValidator()
    rules = {params.get('quality_rules', [])}
    results = await validator.validate_dataframe(df, rules)
    failed = [r for r in results if not r["passed"]]
    if failed:
        print(f"WARNING: {{len(failed)}} quality checks failed")

    # ── LOAD ──
    target = create_ingestor(
        ConnectionType("{params.get('target_type', 'postgresql')}"),
        connection_string="{params.get('target_connection', '')}",
    )
    result = await target.load(df, target_table="{params.get('target_table', 'target_table')}")
    print(f"Loaded {{result.rows_ingested}} rows")

if __name__ == "__main__":
    asyncio.run(etl())
'''

    async def _gen_dbt_model(self, params: dict, fmt: str) -> str:
        model_name = params.get("name", "my_model")
        source_table = params.get("source_table", "raw_data")
        columns = params.get("columns", ["*"])
        filters = params.get("filters", [])

        cols = ",\n    ".join(columns)
        where = ""
        if filters:
            conditions = " AND ".join(filters)
            where = f"\nWHERE\n    {conditions}"

        return f"""-- dbt model: {model_name}
-- Auto-generated by Data Automation Platform

{{{{ config(materialized='table') }}}}

SELECT
    {cols}
FROM
    {{{{ source('raw', '{source_table}') }}}}{where}
"""

    async def _gen_airflow_dag(self, params: dict, fmt: str) -> str:
        dag_id = params.get("name", "my_dag")
        schedule = params.get("schedule", "@daily")
        tasks = params.get("tasks", [])

        task_defs = ""
        task_deps = ""
        for t in tasks:
            task_name = t.get("name", "task")
            task_defs += f"""
    {task_name} = PythonOperator(
        task_id="{task_name}",
        python_callable=lambda: print("{task_name} executed"),
    )
"""
            for dep in t.get("depends_on", []):
                task_deps += f"    {dep} >> {task_name}\n"

        return f'''"""Auto-generated Airflow DAG: {dag_id}"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {{
    "owner": "data-automation",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}}

with DAG(
    dag_id="{dag_id}",
    default_args=default_args,
    schedule_interval="{schedule}",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:
{task_defs}
{task_deps}
'''
