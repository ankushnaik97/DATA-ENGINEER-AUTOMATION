"""Code generation API routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from app.core.auth import get_current_user
from app.models.user import User

from app.schemas.schemas import CodeGenRequest
from app.services.codegen.generator import CodeGenerator

router = APIRouter(prefix="/codegen", tags=["Code Generation"])

_generator = CodeGenerator()


@router.get("/templates")
async def list_templates(user: User = Depends(get_current_user)):
    """List available code generation templates."""
    return {
        "templates": [
            {
                "type": "pipeline",
                "description": "Generate pipeline configuration",
                "formats": ["python", "yaml"],
                "params": ["name", "tasks", "schedule"],
            },
            {
                "type": "ingestion",
                "description": "Generate data ingestion script",
                "formats": ["python"],
                "params": ["source_type", "source", "target", "table"],
            },
            {
                "type": "transformation",
                "description": "Generate transformation script",
                "formats": ["python"],
                "params": ["transformations", "input_file", "output_file"],
            },
            {
                "type": "quality_check",
                "description": "Generate data quality check script",
                "formats": ["python"],
                "params": ["table", "columns", "file"],
            },
            {
                "type": "create_table",
                "description": "Generate CREATE TABLE SQL",
                "formats": ["sql"],
                "params": ["schema", "dialect"],
            },
            {
                "type": "etl_script",
                "description": "Generate full ETL script",
                "formats": ["python"],
                "params": ["source_type", "source_connection", "extract_query", "transformations", "target_type", "target_connection", "target_table"],
            },
            {
                "type": "dbt_model",
                "description": "Generate dbt model",
                "formats": ["sql"],
                "params": ["name", "source_table", "columns", "filters"],
            },
            {
                "type": "airflow_dag",
                "description": "Generate Airflow DAG",
                "formats": ["python"],
                "params": ["name", "schedule", "tasks"],
            },
        ]
    }


@router.post("/generate")
async def generate_code(request: CodeGenRequest, user: User = Depends(get_current_user)):
    """Generate code from a template."""
    code = await _generator.generate(
        template_type=request.template_type,
        params=request.params,
        output_format=request.output_format,
    )
    return {"template_type": request.template_type, "format": request.output_format, "code": code}


@router.post("/generate/raw")
async def generate_code_raw(request: CodeGenRequest, user: User = Depends(get_current_user)):
    """Generate code and return as plain text (for direct use)."""
    code = await _generator.generate(
        template_type=request.template_type,
        params=request.params,
        output_format=request.output_format,
    )
    return PlainTextResponse(code)
