"""Tool Registry - Catalog of all supported data engineering tools."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class CredentialField:
    """Defines one credential field for a tool."""
    name: str
    label: str
    field_type: str = "text"        # text, password, textarea, select, file
    required: bool = True
    placeholder: str = ""
    help_text: str = ""
    options: list[str] = field(default_factory=list)  # for select type


@dataclass
class ToolDefinition:
    """Defines a data engineering tool."""
    id: str
    name: str
    category: str
    description: str
    icon: str                                # emoji or icon class
    website: str
    credential_fields: list[CredentialField]
    actions: list[str]                       # what this tool can do
    tags: list[str] = field(default_factory=list)


# ── Tool Categories ──────────────────────────────────────

CATEGORIES = {
    "data_warehouse": {"name": "Data Warehouses", "icon": "🏢", "description": "Cloud & on-prem data warehouses"},
    "database": {"name": "Databases", "icon": "🗄️", "description": "Relational & NoSQL databases"},
    "cloud_storage": {"name": "Cloud Storage", "icon": "☁️", "description": "Object & file storage services"},
    "etl_integration": {"name": "ETL & Integration", "icon": "🔄", "description": "Data integration & ETL platforms"},
    "streaming": {"name": "Streaming", "icon": "⚡", "description": "Real-time data streaming platforms"},
    "orchestration": {"name": "Orchestration", "icon": "🎯", "description": "Workflow & pipeline orchestration"},
    "transformation": {"name": "Transformation", "icon": "🔧", "description": "Data transformation tools"},
    "visualization": {"name": "Visualization & BI", "icon": "📊", "description": "Dashboards & reporting tools"},
    "data_quality": {"name": "Data Quality", "icon": "✅", "description": "Data quality & testing tools"},
    "version_control": {"name": "Version Control", "icon": "📁", "description": "Code & data versioning"},
    "monitoring": {"name": "Monitoring & Alerting", "icon": "📡", "description": "System monitoring & alerting"},
    "compute": {"name": "Compute & Processing", "icon": "⚙️", "description": "Data processing engines"},
    "api_services": {"name": "API & SaaS", "icon": "🌐", "description": "API-based data services"},
    "ai_providers": {"name": "AI Providers", "icon": "🤖", "description": "AI/LLM providers for intelligent automation"},
}


# ── All Tool Definitions ─────────────────────────────────

TOOLS: list[ToolDefinition] = [

    # ───── Data Warehouses ─────
    ToolDefinition(
        id="snowflake",
        name="Snowflake",
        category="data_warehouse",
        description="Cloud data warehouse with auto-scaling compute and storage separation",
        icon="❄️",
        website="https://snowflake.com",
        credential_fields=[
            CredentialField("account", "Account Identifier", placeholder="xy12345.us-east-1"),
            CredentialField("username", "Username"),
            CredentialField("password", "Password", field_type="password"),
            CredentialField("warehouse", "Warehouse", placeholder="COMPUTE_WH"),
            CredentialField("database", "Database", required=False),
            CredentialField("schema", "Schema", required=False, placeholder="PUBLIC"),
            CredentialField("role", "Role", required=False, placeholder="SYSADMIN"),
        ],
        actions=["query", "list_databases", "list_tables", "get_schema", "load_data", "unload_data", "create_table", "run_sql"],
        tags=["cloud", "sql", "analytics"],
    ),
    ToolDefinition(
        id="bigquery",
        name="Google BigQuery",
        category="data_warehouse",
        description="Google Cloud serverless data warehouse for analytics at scale",
        icon="🔷",
        website="https://cloud.google.com/bigquery",
        credential_fields=[
            CredentialField("project_id", "GCP Project ID", placeholder="my-gcp-project"),
            CredentialField("service_account_json", "Service Account Key (JSON)", field_type="textarea",
                          help_text="Paste the full JSON key file content"),
            CredentialField("dataset", "Default Dataset", required=False),
            CredentialField("location", "Location", required=False, placeholder="US"),
        ],
        actions=["query", "list_datasets", "list_tables", "get_schema", "load_data", "export_data", "create_table", "run_sql"],
        tags=["cloud", "google", "serverless", "sql"],
    ),
    ToolDefinition(
        id="redshift",
        name="Amazon Redshift",
        category="data_warehouse",
        description="AWS cloud data warehouse optimized for analytics workloads",
        icon="🟥",
        website="https://aws.amazon.com/redshift",
        credential_fields=[
            CredentialField("host", "Cluster Endpoint", placeholder="my-cluster.abc123.us-east-1.redshift.amazonaws.com"),
            CredentialField("port", "Port", placeholder="5439"),
            CredentialField("database", "Database", placeholder="dev"),
            CredentialField("username", "Username"),
            CredentialField("password", "Password", field_type="password"),
            CredentialField("schema", "Schema", required=False, placeholder="public"),
        ],
        actions=["query", "list_schemas", "list_tables", "get_schema", "load_data", "unload_to_s3", "run_sql"],
        tags=["cloud", "aws", "sql"],
    ),
    ToolDefinition(
        id="databricks",
        name="Databricks",
        category="data_warehouse",
        description="Unified analytics platform for data engineering, science, and ML",
        icon="🧱",
        website="https://databricks.com",
        credential_fields=[
            CredentialField("host", "Workspace URL", placeholder="https://adb-123456.azuredatabricks.net"),
            CredentialField("token", "Access Token", field_type="password", help_text="Personal access token"),
            CredentialField("http_path", "SQL Warehouse HTTP Path", placeholder="/sql/1.0/warehouses/abc123"),
            CredentialField("catalog", "Unity Catalog", required=False, placeholder="main"),
            CredentialField("schema", "Schema", required=False, placeholder="default"),
        ],
        actions=["query", "list_catalogs", "list_tables", "run_notebook", "run_sql", "list_jobs", "trigger_job"],
        tags=["cloud", "spark", "ml", "lakehouse"],
    ),

    # ───── Databases ─────
    ToolDefinition(
        id="postgresql",
        name="PostgreSQL",
        category="database",
        description="Powerful open-source relational database",
        icon="🐘",
        website="https://postgresql.org",
        credential_fields=[
            CredentialField("host", "Host", placeholder="localhost"),
            CredentialField("port", "Port", placeholder="5432"),
            CredentialField("database", "Database"),
            CredentialField("username", "Username"),
            CredentialField("password", "Password", field_type="password"),
            CredentialField("schema", "Schema", required=False, placeholder="public"),
            CredentialField("ssl_mode", "SSL Mode", field_type="select", required=False,
                          options=["disable", "allow", "prefer", "require", "verify-ca", "verify-full"]),
        ],
        actions=["query", "list_tables", "get_schema", "load_data", "export_data", "run_sql", "create_table"],
        tags=["open-source", "sql", "relational"],
    ),
    ToolDefinition(
        id="mysql",
        name="MySQL",
        category="database",
        description="Popular open-source relational database",
        icon="🐬",
        website="https://mysql.com",
        credential_fields=[
            CredentialField("host", "Host", placeholder="localhost"),
            CredentialField("port", "Port", placeholder="3306"),
            CredentialField("database", "Database"),
            CredentialField("username", "Username"),
            CredentialField("password", "Password", field_type="password"),
        ],
        actions=["query", "list_tables", "get_schema", "load_data", "export_data", "run_sql"],
        tags=["open-source", "sql", "relational"],
    ),
    ToolDefinition(
        id="mssql",
        name="Microsoft SQL Server",
        category="database",
        description="Enterprise relational database by Microsoft",
        icon="🟦",
        website="https://microsoft.com/sql-server",
        credential_fields=[
            CredentialField("host", "Server", placeholder="localhost"),
            CredentialField("port", "Port", placeholder="1433"),
            CredentialField("database", "Database"),
            CredentialField("username", "Username"),
            CredentialField("password", "Password", field_type="password"),
            CredentialField("driver", "Driver", required=False, placeholder="ODBC Driver 18 for SQL Server"),
        ],
        actions=["query", "list_tables", "get_schema", "load_data", "run_sql"],
        tags=["enterprise", "sql", "microsoft"],
    ),
    ToolDefinition(
        id="mongodb",
        name="MongoDB",
        category="database",
        description="Document-oriented NoSQL database",
        icon="🍃",
        website="https://mongodb.com",
        credential_fields=[
            CredentialField("connection_string", "Connection URI", placeholder="mongodb+srv://user:pass@cluster.mongodb.net/"),
            CredentialField("database", "Database"),
        ],
        actions=["query", "list_collections", "find", "insert", "aggregate", "export_data"],
        tags=["nosql", "document", "cloud"],
    ),
    ToolDefinition(
        id="redis",
        name="Redis",
        category="database",
        description="In-memory data store for caching, streaming, and more",
        icon="🔴",
        website="https://redis.io",
        credential_fields=[
            CredentialField("host", "Host", placeholder="localhost"),
            CredentialField("port", "Port", placeholder="6379"),
            CredentialField("password", "Password", field_type="password", required=False),
            CredentialField("db", "Database Number", required=False, placeholder="0"),
            CredentialField("ssl", "Use SSL", field_type="select", required=False, options=["false", "true"]),
        ],
        actions=["get", "set", "list_keys", "stream_read", "stream_write", "pub_sub"],
        tags=["nosql", "cache", "streaming"],
    ),
    ToolDefinition(
        id="sqlite",
        name="SQLite",
        category="database",
        description="Lightweight file-based SQL database",
        icon="📦",
        website="https://sqlite.org",
        credential_fields=[
            CredentialField("database_path", "Database File Path", placeholder="./data/my_database.db"),
        ],
        actions=["query", "list_tables", "get_schema", "load_data", "run_sql"],
        tags=["local", "file", "sql"],
    ),

    # ───── Cloud Storage ─────
    ToolDefinition(
        id="aws_s3",
        name="Amazon S3",
        category="cloud_storage",
        description="AWS object storage for data lakes and file storage",
        icon="🪣",
        website="https://aws.amazon.com/s3",
        credential_fields=[
            CredentialField("aws_access_key_id", "Access Key ID"),
            CredentialField("aws_secret_access_key", "Secret Access Key", field_type="password"),
            CredentialField("region", "Region", placeholder="us-east-1"),
            CredentialField("bucket", "Default Bucket", required=False),
        ],
        actions=["list_buckets", "list_files", "upload", "download", "delete", "copy", "sync"],
        tags=["cloud", "aws", "object-storage"],
    ),
    ToolDefinition(
        id="gcs",
        name="Google Cloud Storage",
        category="cloud_storage",
        description="Google Cloud object storage for data and analytics",
        icon="🪣",
        website="https://cloud.google.com/storage",
        credential_fields=[
            CredentialField("project_id", "GCP Project ID"),
            CredentialField("service_account_json", "Service Account Key (JSON)", field_type="textarea"),
            CredentialField("bucket", "Default Bucket", required=False),
        ],
        actions=["list_buckets", "list_files", "upload", "download", "delete", "copy"],
        tags=["cloud", "google", "object-storage"],
    ),
    ToolDefinition(
        id="azure_blob",
        name="Azure Blob Storage",
        category="cloud_storage",
        description="Microsoft Azure object storage for unstructured data",
        icon="🔵",
        website="https://azure.microsoft.com/services/storage/blobs",
        credential_fields=[
            CredentialField("connection_string", "Connection String", field_type="password",
                          help_text="Found in Azure Portal > Storage Account > Access Keys"),
            CredentialField("container", "Default Container", required=False),
        ],
        actions=["list_containers", "list_blobs", "upload", "download", "delete"],
        tags=["cloud", "azure", "object-storage"],
    ),

    # ───── ETL & Integration ─────
    ToolDefinition(
        id="fivetran",
        name="Fivetran",
        category="etl_integration",
        description="Automated data integration with 300+ pre-built connectors",
        icon="🔗",
        website="https://fivetran.com",
        credential_fields=[
            CredentialField("api_key", "API Key"),
            CredentialField("api_secret", "API Secret", field_type="password"),
        ],
        actions=["list_connectors", "sync_connector", "get_sync_status", "pause_connector", "resume_connector", "list_destinations"],
        tags=["managed", "etl", "integration"],
    ),
    ToolDefinition(
        id="airbyte",
        name="Airbyte",
        category="etl_integration",
        description="Open-source data integration platform with 350+ connectors",
        icon="🔄",
        website="https://airbyte.com",
        credential_fields=[
            CredentialField("host", "Airbyte Server URL", placeholder="http://localhost:8000"),
            CredentialField("username", "Username", required=False, placeholder="airbyte"),
            CredentialField("password", "Password", field_type="password", required=False),
        ],
        actions=["list_sources", "list_destinations", "list_connections", "trigger_sync", "get_sync_status", "create_connection"],
        tags=["open-source", "etl", "integration"],
    ),
    ToolDefinition(
        id="stitch",
        name="Stitch Data",
        category="etl_integration",
        description="Simple cloud-first data integration by Talend",
        icon="🧵",
        website="https://stitchdata.com",
        credential_fields=[
            CredentialField("api_token", "API Access Token", field_type="password"),
        ],
        actions=["list_sources", "list_destinations", "get_extraction_status", "start_extraction"],
        tags=["managed", "etl", "cloud"],
    ),

    # ───── Streaming ─────
    ToolDefinition(
        id="kafka",
        name="Apache Kafka",
        category="streaming",
        description="Distributed event streaming platform for real-time data pipelines",
        icon="📨",
        website="https://kafka.apache.org",
        credential_fields=[
            CredentialField("bootstrap_servers", "Bootstrap Servers", placeholder="localhost:9092"),
            CredentialField("security_protocol", "Security Protocol", field_type="select",
                          options=["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"], required=False),
            CredentialField("sasl_username", "SASL Username", required=False),
            CredentialField("sasl_password", "SASL Password", field_type="password", required=False),
            CredentialField("schema_registry_url", "Schema Registry URL", required=False, placeholder="http://localhost:8081"),
        ],
        actions=["list_topics", "produce", "consume", "create_topic", "describe_topic", "get_consumer_groups"],
        tags=["streaming", "events", "distributed"],
    ),
    ToolDefinition(
        id="aws_kinesis",
        name="AWS Kinesis",
        category="streaming",
        description="Amazon real-time data streaming service",
        icon="🌊",
        website="https://aws.amazon.com/kinesis",
        credential_fields=[
            CredentialField("aws_access_key_id", "Access Key ID"),
            CredentialField("aws_secret_access_key", "Secret Access Key", field_type="password"),
            CredentialField("region", "Region", placeholder="us-east-1"),
        ],
        actions=["list_streams", "put_record", "get_records", "describe_stream", "create_stream"],
        tags=["cloud", "aws", "streaming"],
    ),

    # ───── Orchestration ─────
    ToolDefinition(
        id="airflow",
        name="Apache Airflow",
        category="orchestration",
        description="Platform to programmatically author, schedule, and monitor workflows",
        icon="🌬️",
        website="https://airflow.apache.org",
        credential_fields=[
            CredentialField("host", "Airflow Webserver URL", placeholder="http://localhost:8080"),
            CredentialField("username", "Username", placeholder="admin"),
            CredentialField("password", "Password", field_type="password"),
        ],
        actions=["list_dags", "trigger_dag", "get_dag_runs", "pause_dag", "unpause_dag", "get_task_logs", "list_connections"],
        tags=["orchestration", "scheduling", "open-source"],
    ),
    ToolDefinition(
        id="prefect",
        name="Prefect",
        category="orchestration",
        description="Modern workflow orchestration with dynamic, code-first pipelines",
        icon="🔵",
        website="https://prefect.io",
        credential_fields=[
            CredentialField("api_url", "Prefect API URL", placeholder="https://api.prefect.cloud/api"),
            CredentialField("api_key", "API Key", field_type="password"),
            CredentialField("workspace_id", "Workspace ID", required=False),
        ],
        actions=["list_flows", "run_flow", "list_deployments", "get_flow_runs", "cancel_flow_run"],
        tags=["orchestration", "cloud", "python"],
    ),
    ToolDefinition(
        id="dagster",
        name="Dagster",
        category="orchestration",
        description="Data orchestrator for ML, analytics, and ETL with software-defined assets",
        icon="🗡️",
        website="https://dagster.io",
        credential_fields=[
            CredentialField("host", "Dagster Webserver URL", placeholder="http://localhost:3000"),
            CredentialField("api_token", "API Token", field_type="password", required=False),
        ],
        actions=["list_jobs", "launch_run", "list_assets", "materialize_asset", "get_run_status"],
        tags=["orchestration", "assets", "open-source"],
    ),

    # ───── Transformation ─────
    ToolDefinition(
        id="dbt",
        name="dbt (data build tool)",
        category="transformation",
        description="Transform data in your warehouse using SQL with version control & testing",
        icon="🔶",
        website="https://getdbt.com",
        credential_fields=[
            CredentialField("api_token", "dbt Cloud API Token", field_type="password",
                          help_text="Leave empty for dbt Core (CLI)"),
            CredentialField("account_id", "Account ID", required=False),
            CredentialField("project_id", "Project ID", required=False),
            CredentialField("host", "dbt Cloud URL", required=False, placeholder="https://cloud.getdbt.com"),
        ],
        actions=["list_projects", "list_jobs", "trigger_job", "get_run_status", "list_models", "get_model_details"],
        tags=["transformation", "sql", "analytics-engineering"],
    ),
    ToolDefinition(
        id="spark",
        name="Apache Spark",
        category="transformation",
        description="Unified analytics engine for large-scale data processing",
        icon="✨",
        website="https://spark.apache.org",
        credential_fields=[
            CredentialField("master_url", "Spark Master URL", placeholder="spark://localhost:7077",
                          help_text="Or 'local[*]' for local mode"),
            CredentialField("app_name", "Application Name", required=False, placeholder="DataAutomation"),
            CredentialField("config", "Extra Spark Config (JSON)", field_type="textarea", required=False),
        ],
        actions=["submit_job", "list_applications", "get_application_status", "run_sql", "kill_application"],
        tags=["big-data", "distributed", "processing"],
    ),

    # ───── Visualization & BI ─────
    ToolDefinition(
        id="tableau",
        name="Tableau",
        category="visualization",
        description="Visual analytics platform for business intelligence",
        icon="📊",
        website="https://tableau.com",
        credential_fields=[
            CredentialField("server_url", "Tableau Server/Online URL", placeholder="https://10ax.online.tableau.com"),
            CredentialField("token_name", "Personal Access Token Name"),
            CredentialField("token_value", "Personal Access Token", field_type="password"),
            CredentialField("site_id", "Site ID", required=False),
        ],
        actions=["list_workbooks", "list_datasources", "refresh_datasource", "download_workbook", "publish_workbook"],
        tags=["bi", "visualization", "enterprise"],
    ),
    ToolDefinition(
        id="looker",
        name="Looker",
        category="visualization",
        description="Google Cloud business intelligence and analytics platform",
        icon="👀",
        website="https://cloud.google.com/looker",
        credential_fields=[
            CredentialField("base_url", "Looker Instance URL", placeholder="https://mycompany.looker.com:19999"),
            CredentialField("client_id", "Client ID"),
            CredentialField("client_secret", "Client Secret", field_type="password"),
        ],
        actions=["list_looks", "list_dashboards", "run_look", "run_query", "list_models"],
        tags=["bi", "google", "analytics"],
    ),
    ToolDefinition(
        id="powerbi",
        name="Power BI",
        category="visualization",
        description="Microsoft business analytics and visualization service",
        icon="📈",
        website="https://powerbi.microsoft.com",
        credential_fields=[
            CredentialField("client_id", "Application (Client) ID"),
            CredentialField("client_secret", "Client Secret", field_type="password"),
            CredentialField("tenant_id", "Tenant ID"),
            CredentialField("workspace_id", "Workspace ID", required=False),
        ],
        actions=["list_datasets", "refresh_dataset", "list_reports", "list_dashboards", "get_refresh_history"],
        tags=["bi", "microsoft", "cloud"],
    ),
    ToolDefinition(
        id="metabase",
        name="Metabase",
        category="visualization",
        description="Open-source business intelligence tool for quick analytics",
        icon="📉",
        website="https://metabase.com",
        credential_fields=[
            CredentialField("host", "Metabase URL", placeholder="http://localhost:3000"),
            CredentialField("username", "Email/Username"),
            CredentialField("password", "Password", field_type="password"),
        ],
        actions=["list_databases", "list_questions", "run_question", "list_dashboards", "create_question"],
        tags=["bi", "open-source", "analytics"],
    ),

    # ───── Data Quality ─────
    ToolDefinition(
        id="great_expectations",
        name="Great Expectations",
        category="data_quality",
        description="Python library for data validation, documentation, and profiling",
        icon="✅",
        website="https://greatexpectations.io",
        credential_fields=[
            CredentialField("project_path", "GX Project Directory", placeholder="./great_expectations",
                          help_text="Path to your great_expectations/ directory"),
            CredentialField("cloud_token", "GX Cloud Token", field_type="password", required=False),
            CredentialField("cloud_org_id", "GX Cloud Org ID", required=False),
        ],
        actions=["list_suites", "run_checkpoint", "create_expectation", "list_datasources", "get_validation_results"],
        tags=["quality", "testing", "python"],
    ),
    ToolDefinition(
        id="soda",
        name="Soda",
        category="data_quality",
        description="Data quality monitoring and testing platform",
        icon="🥤",
        website="https://soda.io",
        credential_fields=[
            CredentialField("api_key_id", "API Key ID"),
            CredentialField("api_key_secret", "API Key Secret", field_type="password"),
            CredentialField("cloud_host", "Soda Cloud URL", required=False, placeholder="https://cloud.soda.io"),
        ],
        actions=["list_checks", "run_scan", "get_scan_results", "list_datasets", "create_check"],
        tags=["quality", "monitoring", "cloud"],
    ),

    # ───── Version Control ─────
    ToolDefinition(
        id="github",
        name="GitHub",
        category="version_control",
        description="Code hosting and collaboration platform for version control",
        icon="🐱",
        website="https://github.com",
        credential_fields=[
            CredentialField("token", "Personal Access Token", field_type="password",
                          help_text="Generate at github.com/settings/tokens"),
            CredentialField("organization", "Organization", required=False),
        ],
        actions=["list_repos", "create_repo", "list_branches", "create_pr", "list_prs", "get_commits", "trigger_workflow"],
        tags=["git", "collaboration", "ci-cd"],
    ),
    ToolDefinition(
        id="gitlab",
        name="GitLab",
        category="version_control",
        description="Complete DevOps platform with Git repository management",
        icon="🦊",
        website="https://gitlab.com",
        credential_fields=[
            CredentialField("host", "GitLab URL", placeholder="https://gitlab.com"),
            CredentialField("token", "Private Token", field_type="password"),
        ],
        actions=["list_projects", "list_branches", "create_mr", "list_mrs", "trigger_pipeline", "list_pipelines"],
        tags=["git", "devops", "ci-cd"],
    ),

    # ───── Monitoring & Alerting ─────
    ToolDefinition(
        id="datadog",
        name="Datadog",
        category="monitoring",
        description="Cloud monitoring and analytics platform",
        icon="🐕",
        website="https://datadoghq.com",
        credential_fields=[
            CredentialField("api_key", "API Key", field_type="password"),
            CredentialField("app_key", "Application Key", field_type="password"),
            CredentialField("site", "Datadog Site", field_type="select",
                          options=["datadoghq.com", "datadoghq.eu", "us3.datadoghq.com", "us5.datadoghq.com"],
                          required=False),
        ],
        actions=["send_metric", "list_monitors", "create_monitor", "send_event", "query_metrics"],
        tags=["monitoring", "metrics", "apm"],
    ),
    ToolDefinition(
        id="pagerduty",
        name="PagerDuty",
        category="monitoring",
        description="Digital operations management for incident response",
        icon="🚨",
        website="https://pagerduty.com",
        credential_fields=[
            CredentialField("api_token", "API Token", field_type="password"),
            CredentialField("service_id", "Default Service ID", required=False),
        ],
        actions=["list_incidents", "create_incident", "resolve_incident", "list_services", "trigger_alert"],
        tags=["incident", "alerting", "on-call"],
    ),
    ToolDefinition(
        id="slack",
        name="Slack",
        category="monitoring",
        description="Send alerts and notifications to Slack channels",
        icon="💬",
        website="https://slack.com",
        credential_fields=[
            CredentialField("webhook_url", "Incoming Webhook URL", field_type="password",
                          placeholder="https://hooks.slack.com/services/T.../B.../xxx"),
            CredentialField("bot_token", "Bot Token", field_type="password", required=False,
                          help_text="For advanced API access (xoxb-...)"),
            CredentialField("default_channel", "Default Channel", required=False, placeholder="#data-alerts"),
        ],
        actions=["send_message", "send_alert", "upload_file", "list_channels"],
        tags=["notifications", "chat", "alerting"],
    ),

    # ───── Compute & Processing ─────
    ToolDefinition(
        id="aws_emr",
        name="AWS EMR",
        category="compute",
        description="Amazon managed cluster platform for big data processing (Spark, Hive, Presto)",
        icon="🔥",
        website="https://aws.amazon.com/emr",
        credential_fields=[
            CredentialField("aws_access_key_id", "Access Key ID"),
            CredentialField("aws_secret_access_key", "Secret Access Key", field_type="password"),
            CredentialField("region", "Region", placeholder="us-east-1"),
        ],
        actions=["list_clusters", "create_cluster", "submit_step", "get_cluster_status", "terminate_cluster"],
        tags=["cloud", "aws", "big-data"],
    ),
    ToolDefinition(
        id="google_dataproc",
        name="Google Dataproc",
        category="compute",
        description="Google Cloud managed Spark and Hadoop service",
        icon="⚡",
        website="https://cloud.google.com/dataproc",
        credential_fields=[
            CredentialField("project_id", "GCP Project ID"),
            CredentialField("service_account_json", "Service Account Key (JSON)", field_type="textarea"),
            CredentialField("region", "Region", placeholder="us-central1"),
        ],
        actions=["list_clusters", "create_cluster", "submit_job", "get_job_status", "delete_cluster"],
        tags=["cloud", "google", "big-data"],
    ),

    # ───── API & SaaS ─────
    ToolDefinition(
        id="rest_api",
        name="Custom REST API",
        category="api_services",
        description="Connect to any REST API with custom authentication",
        icon="🌐",
        website="",
        credential_fields=[
            CredentialField("base_url", "Base URL", placeholder="https://api.example.com/v1"),
            CredentialField("auth_type", "Auth Type", field_type="select",
                          options=["none", "api_key", "bearer_token", "basic_auth", "oauth2"]),
            CredentialField("api_key", "API Key / Token", field_type="password", required=False),
            CredentialField("username", "Username (for Basic Auth)", required=False),
            CredentialField("password", "Password (for Basic Auth)", field_type="password", required=False),
            CredentialField("headers", "Custom Headers (JSON)", field_type="textarea", required=False),
        ],
        actions=["get", "post", "put", "delete", "paginate", "webhook"],
        tags=["api", "custom", "integration"],
    ),
    ToolDefinition(
        id="graphql_api",
        name="GraphQL API",
        category="api_services",
        description="Connect to any GraphQL API endpoint",
        icon="◈",
        website="",
        credential_fields=[
            CredentialField("endpoint", "GraphQL Endpoint URL", placeholder="https://api.example.com/graphql"),
            CredentialField("auth_token", "Bearer Token", field_type="password", required=False),
            CredentialField("headers", "Custom Headers (JSON)", field_type="textarea", required=False),
        ],
        actions=["query", "mutation", "introspect_schema"],
        tags=["api", "graphql", "custom"],
    ),

    # ───── AI Providers ─────
    ToolDefinition(
        id="openai",
        name="OpenAI",
        category="ai_providers",
        description="GPT-4o, GPT-4, GPT-3.5 for AI-powered data engineering automation",
        icon="🧠",
        website="https://platform.openai.com",
        credential_fields=[
            CredentialField("api_key", "API Key", field_type="password", placeholder="sk-...",
                          help_text="Get from platform.openai.com/api-keys"),
            CredentialField("model", "Model", field_type="select",
                          options=["gpt-4o", "gpt-4o-mini", "gpt-4-turbo", "gpt-4", "gpt-3.5-turbo"],
                          required=False),
            CredentialField("organization", "Organization ID", required=False),
        ],
        actions=["chat", "analyze_schema", "generate_sql", "suggest_transforms", "detect_anomalies",
                 "build_pipeline", "fix_errors", "optimize_query", "explain_data", "generate_code"],
        tags=["ai", "llm", "gpt", "automation"],
    ),
    ToolDefinition(
        id="anthropic",
        name="Anthropic (Claude)",
        category="ai_providers",
        description="Claude 4, Claude 3.5 for advanced reasoning and data analysis",
        icon="🟤",
        website="https://console.anthropic.com",
        credential_fields=[
            CredentialField("api_key", "API Key", field_type="password", placeholder="sk-ant-...",
                          help_text="Get from console.anthropic.com/settings/keys"),
            CredentialField("model", "Model", field_type="select",
                          options=["claude-sonnet-4-20250514", "claude-3-5-sonnet-20241022", "claude-3-5-haiku-20241022", "claude-3-opus-20240229"],
                          required=False),
        ],
        actions=["chat", "analyze_schema", "generate_sql", "suggest_transforms", "detect_anomalies",
                 "build_pipeline", "fix_errors", "optimize_query", "explain_data", "generate_code"],
        tags=["ai", "llm", "claude", "automation"],
    ),
    ToolDefinition(
        id="google_ai",
        name="Google AI (Gemini)",
        category="ai_providers",
        description="Gemini 2.5 Pro/Flash for multimodal data engineering intelligence",
        icon="💎",
        website="https://aistudio.google.com",
        credential_fields=[
            CredentialField("api_key", "API Key", field_type="password",
                          help_text="Get from aistudio.google.com/apikey"),
            CredentialField("model", "Model", field_type="select",
                          options=["gemini-2.5-pro", "gemini-2.5-flash", "gemini-2.0-flash", "gemini-1.5-pro"],
                          required=False),
        ],
        actions=["chat", "analyze_schema", "generate_sql", "suggest_transforms", "detect_anomalies",
                 "build_pipeline", "fix_errors", "optimize_query", "explain_data", "generate_code"],
        tags=["ai", "llm", "gemini", "google"],
    ),
    ToolDefinition(
        id="ollama",
        name="Ollama (Local AI)",
        category="ai_providers",
        description="Run open-source LLMs locally - Llama 3, Mixtral, CodeLlama, Phi",
        icon="🦙",
        website="https://ollama.com",
        credential_fields=[
            CredentialField("host", "Ollama Server URL", placeholder="http://localhost:11434"),
            CredentialField("model", "Model", placeholder="llama3",
                          help_text="Model name installed locally (llama3, mixtral, codellama, phi3)"),
        ],
        actions=["chat", "analyze_schema", "generate_sql", "suggest_transforms", "detect_anomalies",
                 "build_pipeline", "fix_errors", "optimize_query", "explain_data", "generate_code"],
        tags=["ai", "llm", "local", "open-source", "privacy"],
    ),
]


# ── Lookup helpers ────────────────────────────────────────

TOOL_MAP: dict[str, ToolDefinition] = {tool.id: tool for tool in TOOLS}


def get_tool(tool_id: str) -> ToolDefinition | None:
    return TOOL_MAP.get(tool_id)


def get_tools_by_category(category: str) -> list[ToolDefinition]:
    return [t for t in TOOLS if t.category == category]


def get_all_categories() -> dict:
    return CATEGORIES


def search_tools(query: str) -> list[ToolDefinition]:
    q = query.lower()
    return [t for t in TOOLS if q in t.name.lower() or q in t.description.lower()
            or any(q in tag for tag in t.tags)]
