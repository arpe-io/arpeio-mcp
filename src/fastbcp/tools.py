"""
FastBCP MCP tool handlers.

This module provides the tool definitions and handler functions
for FastBCP MCP tools, extracted from the original server.py.
"""

import logging
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from mcp.types import Tool, ToolAnnotations, TextContent
from pydantic import ValidationError

from .validators import (
    ExportRequest,
    ParallelismSuggestionRequest,
    SourceConnectionType,
    OutputFormat,
    ParallelismMethod,
    StorageTarget,
    ParquetCompression,
    LogLevel,
    DecimalSeparator,
    ApplicationIntent,
    BoolFormat,
    BACKUP_TYPES,
    BACKUP_MSSQL_CHANGE_READ_MODES,
    backup_driver_option,
    names_log_backups,
)
from src.base.backup_asof import asof_point
from src.base.secret_references import is_secret_reference, secret_references, secret_store
from src.base.error_patterns import diagnose_cli_error
from src.base.command_line import command_input_schema, join_command, parse_command
from src.base.structured import make_output_schema, respond
from .command_builder import CommandBuilder, FastBCPError, get_supported_formats, suggest_parallelism_method
from .version import check_version_compatibility


logger = logging.getLogger(__name__)


# Structured-output schemas shared by the preview and execute tools. Only `status`
# is required (see make_output_schema), so success and error payloads both validate.
PREVIEW_OUTPUT_SCHEMA = make_output_schema({
    "command": {
        "type": "array",
        "items": {"type": "string"},
        "description": "Full CLI argv with real credentials, ready to hand to the execute tool.",
    },
    "command_string": {
        "type": "string",
        "description": "The argv quoted into one string (POSIX shell quoting, real credentials), accepted as-is by the execute tool.",
    },
    "command_display": {
        "type": "string",
        "description": "The command with passwords masked, safe to show the user.",
    },
    "explanation": {"type": "string", "description": "Human-readable summary of what the command does."},
    "warnings": {"type": "array", "items": {"type": "string"}, "description": "Version-compatibility warnings."},
    "preview_only": {"type": "boolean", "description": "True when no binary is configured (execution unavailable)."},
    "auto_parallelism": {"type": "string", "description": "Parallelism method auto-suggested when none was given."},
    "errors": {"type": "array", "items": {"type": "object"}, "description": "Field-level validation errors (status='error')."},
    "tips": {"type": "array", "items": {"type": "string"}, "description": "Suggested next tool calls to resolve errors."},
})

EXECUTE_OUTPUT_SCHEMA = make_output_schema({
    "success": {"type": "boolean", "description": "True when the command exited 0."},
    "return_code": {"type": "integer", "description": "Process exit code."},
    "stdout": {"type": "string"},
    "stderr": {"type": "string"},
    "diagnostics": {"type": "array", "items": {"type": "string"}, "description": "Parsed hints when the command failed."},
    "log_dir": {"type": "string"},
})


def _suggest_next_steps(errors: list) -> list[str]:
    """Suggest next tools to call based on validation error fields."""
    tips = []
    error_fields = set()
    error_msgs = set()
    for error in errors:
        error_fields.update(str(x) for x in error["loc"])
        error_msgs.add(error["msg"].lower())

    if "type" in error_fields or any("source" in f for f in error_fields):
        tips.append("Tip: Use `fastbcp_info` with action='formats' to see supported source database types and output formats.")
    if "method" in error_fields or "distribute_key_column" in error_fields:
        tips.append("Tip: Use `fastbcp_info` with action='parallelism' to get the optimal parallelism method for your table.")
    if any("storage" in m or "cloud" in m for m in error_msgs):
        tips.append("Tip: Use `fastbcp_info` with action='formats' to see supported storage targets.")

    return tips


def _build_export_explanation(request: ExportRequest) -> str:
    """Build a human-readable explanation of what the export will do."""
    parts = []

    # Source
    if request.source.type in BACKUP_TYPES:
        what = (
            "query" if request.source.query
            else f"table {request.source.schema + '.' if request.source.schema else ''}{request.source.table}"
        )
        read_mode = backup_driver_option(request.source.connect_string, "read_mode")
        if read_mode in BACKUP_MSSQL_CHANGE_READ_MODES:
            parts.append(
                f"Read the changes of {what} ({read_mode}) from the log backups named in "
                f"the connection string (adbc.arpemsbackup.path / file)"
            )
        else:
            where = (
                f"'{request.source.database}' in {request.source.server}"
                if request.source.server
                else "named in the connection string (adbc.arpemsbackup.path / file)"
            )
            parts.append(
                f"Read {what} from {request.source.type} backup files {where}"
            )
            point = (
                asof_point(request.source.query)
                if request.source.type == "backup_mssql" else None
            )
            if point:
                parts.append(
                    f"The table is read as it was at {point} (ASOF, FastBCP 1.8.1+): the log "
                    f"applied up to that point, the transactions still open there left out"
                )
            elif request.source.type == "backup_mssql" and names_log_backups(request.source.database):
                parts.append(
                    "Apply the log backups (.trn): the table as it is at the end of the "
                    "last one (FastBCP 1.7.5+)"
                )
    elif request.source.query:
        server_info = (
            f" ({request.source.server}/{request.source.database})"
            if request.source.server
            else f" ({request.source.database})"
        )
        parts.append(f"Execute query on {request.source.type}{server_info}")
    else:
        source_table = (
            f"{request.source.schema}.{request.source.table}"
            if request.source.schema
            else request.source.table
        )
        parts.append(
            f"Read from {request.source.type} table: {request.source.database}.{source_table}"
        )

    # Output format and destination
    output = request.output
    dest = output.file_output or output.directory or "(not specified)"
    parts.append(f"Export to {output.format.value.upper()} format: {dest}")

    # Parallelism
    if request.options.method.value != "None":
        parallel_desc = f"Parallelism: {request.options.method.value} method"
        if request.options.distribute_key_column:
            parallel_desc += f" on column '{request.options.distribute_key_column}'"
        parallel_desc += f" with degree {request.options.degree}"
        parts.append(parallel_desc)
    else:
        parts.append("Parallelism: None (single-threaded export)")

    # Special options
    if output.timestamped:
        parts.append("Timestamped output filename enabled")
    if output.merge:
        parts.append("Merge parallel output files enabled")
    if output.parquet_compression:
        parts.append(f"Parquet compression: {output.parquet_compression.value}")
    if output.no_header:
        parts.append("Header row omitted")

    return "\n".join(f"{i+1}. {part}" for i, part in enumerate(parts))


def _secret_references_of(source: Dict[str, Any]) -> list[str]:
    """The secret references of the source password and connection string."""
    references = secret_references(source.get("connect_string"))
    if is_secret_reference(source.get("password")):
        references.insert(0, source["password"])
    return list(dict.fromkeys(references))


def create_tools(command_builder: CommandBuilder, config: dict) -> Tuple[list, Any]:
    """Create FastBCP MCP tools and their handler function.

    Args:
        command_builder: Initialized CommandBuilder instance
        config: Configuration dict with keys:
            - timeout (int): Execution timeout in seconds (default: 1800)
            - log_dir (Path): Directory for execution logs
            - path (str): Path to the FastBCP binary

    Returns:
        Tuple of (tools_list, handle_call_async_function)
    """
    timeout = config.get("timeout", 1800)
    log_dir = config.get("log_dir")
    fastbcp_path = config.get("path", "")

    tools = [
        Tool(
            name="fastbcp_preview_export",
            description=(
                "Build and preview a FastBCP export command WITHOUT executing it. "
                "Shows the exact CLI command with passwords masked. "
                "If no parallelism method is specified, one is auto-suggested based on the source database type. "
                "Does NOT test connectivity or execute the export. "
                "After reviewing, pass the command to fastbcp_execute_export."
            ),
            annotations=ToolAnnotations(
                readOnlyHint=True,
                destructiveHint=False,
                idempotentHint=True,
                openWorldHint=False,
            ),
            outputSchema=PREVIEW_OUTPUT_SCHEMA,
            inputSchema={
                "type": "object",
                "properties": {
                    "source": {
                        "type": "object",
                        "properties": {
                            "type": {
                                "type": "string",
                                "enum": [e.value for e in SourceConnectionType],
                                "description": "Source database connection type (e.g., 'pgsql' for PostgreSQL, 'mssql' for SQL Server, 'oraodp' for Oracle, 'mysql' for MySQL). ADBC types 'adbc_mssql' (1.0+), 'adbc_pgsql' (1.1+), 'adbc_oracle' (1.2+), 'adbc_netezza' (1.3+), 'adbc_teradata' (1.4+), 'adbc_db2' (1.7+, IBM Db2, no IBM client needed) and 'adbc_informix' (1.9+, IBM Informix 12.10, 14.10 and 15, no Informix client needed) read through the Arpe ADBC drivers (ArpeMSSQL, ArpePGSQL, ArpeOracle, ArpeNetezza, ArpeTeradata, ArpeDb2, ArpeInformix) and write parquet output only. 'odbc' on an Informix server (FastBCP 1.9+): the query and the parallel methods are written in Informix SQL; prefer 'adbc_informix'. 'backup_mssql' (1.5+, SQL Server backup files: full, differential, encrypted; log backups .trn applied from 1.7.5; a table at a point in time from 1.8.1) and 'backup_rman' (1.6+, Oracle RMAN backup sets: full, incremental from 1.6.8) read backups without restoring them: parquet only, method None or Physical.",
                            },
                            "server": {
                                "type": "string",
                                "description": "Server address (e.g., 'localhost:5432', 'myserver\\\\SQLEXPRESS', 'dbhost:1521'; adbc_db2: 'host[:port]', port 50000 by default; adbc_informix: 'host[:port]' of the DRDA listener (drsoctcp in sqlhosts), port 9089 by default, not the SQLI one, 9088 by convention). For backup_mssql / backup_rman: the directory of the backup files.",
                            },
                            "database": {
                                "type": "string",
                                "description": "Database name (required by adbc_db2 and adbc_informix). For backup_mssql: the backup file names or patterns in the server directory, separated by ';' (e.g. 'sales_full.bak;sales_diff.bak', 'tpch_*.bak'); FastBCP 1.7.5+: log backups too, applied so that the table is read as it is at the end of the last one ('sales_full.bak;sales_log_*.trn'; a pattern such as '*' also applies the .trn files it matches: '*.bak' reads without the log), and paths and '**' as for backup_rman. Leave it empty ('') when connect_string gives adbc.arpemsbackup.path and adbc.arpemsbackup.file. For backup_rman: the backup piece names, paths or patterns, separated by ';' ('full_*'; FastBCP 1.6.8+: 'l0/*;l1/**', '**').",
                            },
                            "schema": {
                                "type": "string",
                                "description": "Schema name (optional)",
                            },
                            "table": {
                                "type": "string",
                                "description": "Table name (optional if query provided)",
                            },
                            "query": {
                                "type": "string",
                                "description": "SQL query (alternative to table). backup_mssql: only 'SELECT * | col1, col2, ... FROM [schema.]table', and from FastBCP 1.8.1 a point in time at the end: 'ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff])' (local time of the SQL Server) or 'ASOF(lsn:<lsn>)', e.g. 'SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)', with every log backup up to the point in database; backup_mssql log events: 'SELECT * FROM arpemsbackup.log_events' (one row per event read from the log, such as DELETE or TRUNCATE); FastBCP 1.9+: with a WHERE applied in the driver, the only backup query with one: commit_time =, >, >=, <, <= '<time>' or BETWEEN 'a' AND 'b', action, schema_name, table_name, object_id = <value> or IN (...), joined by AND; and 'SELECT * FROM arpemsbackup.log_events_summary' (events per time bucket, action and table). backup_rman: only 'SELECT * | col1, col2, ... FROM [[container.]owner.]table'. adbc_informix, and odbc on an Informix server (FastBCP 1.9+): 'SELECT [SKIP n] [FIRST n | LIMIT n] ...' is accepted, the limit applying to each chunk with a parallel method; FOR READ ONLY and FOR UPDATE are refused.",
                            },
                            "user": {"type": "string", "description": "Username. backup_mssql (FastBCP 1.6.6+): the private key file of the certificate of an encrypted or TDE backup. Not used by backup_rman."},
                            "password": {"type": "string", "description": "Password. backup_mssql: the password of the private key file. Not used by backup_rman. FastBCP 1.8.1+: a secret reference instead of the password, as the whole value: '{secret:<store>:<path>}' or '{secret:<path>}' (default store: wincred on Windows, file on Linux); stores env (an environment variable of the FastBCP process), wincred (Windows Credential Manager generic credential, Windows only), keepass ('Group/Sub/Title' or 'uuid:<UUID>' in a KeePass database set by FASTBCP_SECRETS_KEEPASS_FILE) and file (a file of $CREDENTIALS_DIRECTORY, else /run/secrets). FastBCP reads it before connecting and logs only its name; the preview shows it unmasked. Refused with a connect_string: put the reference in the connect_string. Older versions take it literally as the password."},
                            "trusted_auth": {
                                "type": "boolean",
                                "description": "Use trusted authentication. Refused by adbc_teradata, adbc_db2 and adbc_informix; not used by backup_mssql / backup_rman.",
                                "default": False,
                            },
                            "connect_string": {
                                "type": "string",
                                "description": (
                                    "Full connection string (alternative to server/user/password). "
                                    "backup_mssql / backup_rman: driver options only, next to server and database, "
                                    "e.g. 'adbc.arpemsbackup.restore_log=true' (FastBCP 1.7.4+: the table at the end of the log; "
                                    "'false' reads without it, whatever the .trn files). To read the changes of a table "
                                    "from SQL Server log backups (1.7.3+, method None, never with the log applied), give the "
                                    "directory and the files here and leave server and database empty: "
                                    "'adbc.arpemsbackup.path=/var/opt/mssql/backup;"
                                    "adbc.arpemsbackup.file=\"sales_full.bak;sales_log_1.trn\";"
                                    "adbc.arpemsbackup.read_mode=changes' (changes, net_changes or deletes). "
                                    "FastBCP 1.8.1+: a secret reference '{secret:<store>:<path>}' can be the whole value of any key "
                                    "('...;Password={secret:wincred:DWH_reader}') or the password of the user in a uri= "
                                    "('uri=postgresql://reader:{secret:file:pg_reader}@host:5432/db'). adbc_* (1.8.1+): a TLS "
                                    "profile written here ('tls_profile=pqc', also 'TLS Profile=', 'TlsProfile=' or "
                                    "'adbc.<driver>.tls_profile=') wins over FASTBCP_SOURCE_STRICT_SECURITY. "
                                    "adbc_db2 / adbc_informix: TLS is off by default; give 'SSL Mode=verify-full;"
                                    "SSL Root Cert=/path/ca.pem' here, with the SSL port (Informix: a drsocssl listener of its own)."
                                ),
                            },
                            "dsn": {
                                "type": "string",
                                "description": "ODBC DSN name",
                            },
                            "provider": {
                                "type": "string",
                                "description": "OleDB provider name",
                            },
                            "application_intent": {
                                "type": "string",
                                "enum": [e.value for e in ApplicationIntent],
                                "description": "SQL Server application intent",
                            },
                        },
                        "required": ["type", "database"],
                    },
                    "output": {
                        "type": "object",
                        "properties": {
                            "format": {
                                "type": "string",
                                "enum": [e.value for e in OutputFormat],
                                "description": "Output file format. csv/tsv: delimited text. parquet: columnar, compressed, ideal for analytics. json: one JSON object per line (JSONL). bson: binary JSON. xlsx: Excel spreadsheet. binary: raw binary format.",
                            },
                            "file_output": {
                                "type": "string",
                                "description": "Output file path",
                            },
                            "directory": {
                                "type": "string",
                                "description": "Output directory path",
                            },
                            "delimiter": {
                                "type": "string",
                                "description": "Field delimiter (CSV/TSV)",
                            },
                            "quotes": {
                                "type": "string",
                                "description": "Quote character",
                            },
                            "encoding": {
                                "type": "string",
                                "description": "Output file encoding",
                            },
                            "no_header": {
                                "type": "boolean",
                                "description": "Omit header row (CSV/TSV)",
                                "default": False,
                            },
                            "decimal_separator": {
                                "type": "string",
                                "enum": [e.value for e in DecimalSeparator],
                                "description": "Decimal separator for numeric values",
                            },
                            "date_format": {
                                "type": "string",
                                "description": "Date format string",
                            },
                            "bool_format": {
                                "type": "string",
                                "enum": [e.value for e in BoolFormat],
                                "description": "Boolean output format",
                            },
                            "parquet_compression": {
                                "type": "string",
                                "enum": [e.value for e in ParquetCompression],
                                "description": "Parquet compression algorithm",
                            },
                            "timestamped": {
                                "type": "boolean",
                                "description": "Add timestamp to output filename",
                                "default": False,
                            },
                            "merge": {
                                "type": "boolean",
                                "description": "Merge parallel output files into one. true = slower but produces a single file. false (default) = faster, produces N files (one per thread), better for parallel downstream import. Only csv, tsv, bson and binary outputs can be merged from FastBCP 1.8.1: true with parquet, json or xlsx stops the run (exit code 1). A .gz output cannot be merged.",
                                "default": False,
                            },
                        },
                        "required": ["format"],
                    },
                    "options": {
                        "type": "object",
                        "properties": {
                            "method": {
                                "type": "string",
                                "enum": [e.value for e in ParallelismMethod],
                                "description": "Parallelism method. Ntile: even distribution on numeric key. DataDriven: distinct value partitions, works with any data type (one '<column>=<value>' folder per value; from FastBCP 1.8.1 characters such as / : * ? % = in a value are percent-encoded in the folder name). Physical: split on the physical row location, no key needed; resolved to Ctid (PostgreSQL), Rowid (Oracle), Physloc (SQL Server), NZDataSlice (Netezza) or Pages (backup_mssql, backup_rman) from the connection type; needs schema and table (FastBCP 1.4+), except on backup_mssql / backup_rman where a query is accepted too; not available on Teradata, Db2 or Informix. Physloc, Ctid, Rowid, NZDataSlice: the engine-specific names, deprecated since 1.4 (removed in 2.0), still needed on FastBCP < 1.4. RangeId: min/max range of an integer key. Random: modulo of an integer key, approximate distribution (avoid in production). From FastBCP 1.9, Random and RangeId send the rows with a NULL key to the first chunk and Random keeps the rows with a negative key (both were lost before); a key with a fractional part is warned about. Timepartition: partition by time column (FastBCP 0.30+). DBPartition: one chunk per native table partition, for SQL Server, PostgreSQL, Oracle, MySQL, Teradata and Db2 for LUW (adbc_db2, range partitioning); needs schema and table, no key (FastBCP 1.3+); on adbc_informix FastBCP falls back to None with a warning. None: single-threaded. backup_mssql / backup_rman accept only None and Physical. Call `fastbcp_info` with action='parallelism' if unsure.",
                                "default": "None",
                            },
                            "distribute_key_column": {
                                "type": "string",
                                "description": "Column for data distribution. Required when method is RangeId, Random, Ntile, DataDriven or Timepartition (RangeId and Random: an integer column or expression). Not used by Physical or DBPartition.",
                            },
                            "degree": {
                                "type": "integer",
                                "description": "Parallelism degree. 0 = use all CPU cores. Positive integer = exact thread count. Negative integer = cores / abs(value), e.g. -2 on 16 cores = 8 threads. Default 1 = single-threaded.",
                                "default": 1,
                            },
                            "run_id": {
                                "type": "string",
                                "description": "Run ID for logging",
                            },
                            "data_driven_query": {
                                "type": "string",
                                "description": "Custom SQL query for DataDriven parallelism method",
                            },
                            "settings_file": {
                                "type": "string",
                                "description": "Path to custom settings JSON file",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Override log level",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "description": "Suppress the FastBCP banner",
                            },
                            "license_path": {
                                "type": "string",
                                "description": "Path or URL to license file",
                            },
                            "cloud_profile": {
                                "type": "string",
                                "description": "Cloud storage profile name",
                            },
                        },
                    },
                    "config_file": {
                        "type": "string",
                        "description": "Path to a YAML configuration file (--config parameter, requires FastBCP 0.30+). From FastBCP 1.8.1 an unknown or misplaced key stops the run, with a suggestion, instead of being ignored.",
                    },
                    "os_type": {
                        "type": "string",
                        "enum": ["linux", "windows"],
                        "description": "Target operating system for command formatting",
                        "default": "linux",
                    },
                },
                "required": ["source", "output"],
            },
        ),
        Tool(
            name="fastbcp_execute_export",
            description=(
                "Execute a FastBCP export command that was previously built by fastbcp_preview_export. "
                "Requires confirmation=true as a safety gate. "
                "Does NOT build the command — the command must come from a prior fastbcp_preview_export call. "
                "Will fail if the FastBCP binary is not installed."
            ),
            annotations=ToolAnnotations(
                readOnlyHint=False,
                destructiveHint=True,
                idempotentHint=False,
                openWorldHint=True,
            ),
            outputSchema=EXECUTE_OUTPUT_SCHEMA,
            inputSchema={
                "type": "object",
                "properties": {
                    "command": command_input_schema("fastbcp_preview_export"),
                    "confirmation": {
                        "type": "boolean",
                        "description": "Safety gate — must be true to execute. Confirms the user has reviewed the command from fastbcp_preview_export.",
                    },
                },
                "required": ["command", "confirmation"],
            },
        ),
        Tool(
            name="fastbcp_info",
            description=(
                "Get information about FastBCP capabilities, parallelism recommendations, "
                "workflow guidance, or binary version. Use `action` to select what information you need. "
                "Read-only, does not require database connectivity."
            ),
            annotations=ToolAnnotations(
                readOnlyHint=True,
                destructiveHint=False,
                idempotentHint=True,
                openWorldHint=False,
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["formats", "parallelism", "workflow", "version"],
                        "description": (
                            "What information to retrieve. "
                            "formats: list supported source databases, output formats, and storage targets. "
                            "parallelism: get a recommended parallelism method for a specific table (requires source_type, has_numeric_key, table_size_estimate). "
                            "workflow: get a step-by-step export guide with database-specific tips (requires source_type, output_format). "
                            "version: report installed binary version and capabilities."
                        ),
                    },
                    "source_type": {
                        "type": "string",
                        "enum": [e.value for e in SourceConnectionType],
                        "description": "Source database type (required for action=parallelism and action=workflow)",
                    },
                    "has_numeric_key": {
                        "type": "boolean",
                        "description": "Whether the table has a numeric key column (required for action=parallelism)",
                    },
                    "has_identity_column": {
                        "type": "boolean",
                        "description": "Whether the table has an identity/auto-increment column (optional, for action=parallelism)",
                        "default": False,
                    },
                    "table_size_estimate": {
                        "type": "string",
                        "enum": ["small", "medium", "large"],
                        "description": "Estimated table size (required for action=parallelism). small: <100K rows. medium: 100K-10M. large: >10M.",
                    },
                    "output_format": {
                        "type": "string",
                        "enum": [e.value for e in OutputFormat],
                        "description": "Desired output format (required for action=workflow)",
                    },
                    "storage_target": {
                        "type": "string",
                        "enum": [e.value for e in StorageTarget],
                        "description": "Storage target (optional, for action=workflow, default: local)",
                        "default": "local",
                    },
                },
                "required": ["action"],
            },
        ),
    ]

    # --- Handler functions (closures over command_builder, timeout, log_dir, fastbcp_path) ---

    def _physical_supported() -> bool:
        """Whether the detected FastBCP accepts the Physical method (1.4+)."""
        caps = command_builder.version_detector.capabilities
        return caps is None or "Physical" in caps.parallelism_methods

    async def handle_preview_export(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_preview_export tool."""
        if command_builder is None:
            return respond(
                (
                    "Error: FastBCP server failed to initialize.\n"
                    f"Expected binary location: {fastbcp_path}\n"
                    "Please set FASTBCP_PATH environment variable correctly."
                ),
                {
                    "status": "error",
                    "tool": "fastbcp_preview_export",
                    "error": "FastBCP server failed to initialize.",
                },
            )

        try:
            # Extract os_type before passing to ExportRequest (not part of the model)
            os_type_given = "os_type" in arguments
            os_type = arguments.pop("os_type", "linux")

            # Extract config_file before passing to ExportRequest (not part of the model)
            config_file = arguments.pop("config_file", None)

            # Auto-suggest parallelism if not specified
            auto_parallelism_note = None
            suggested_method = None
            options = arguments.get("options") or {}
            method = options.get("method", "None")
            if str(method).strip().lower() == "none" and options.get("degree", 1) == 1:
                source_type = (arguments.get("source") or {}).get("type", "")
                if source_type:
                    suggestion = suggest_parallelism_method(
                        source_type,
                        has_numeric_key=False,
                        has_identity_column=False,
                        table_size_estimate="medium",
                        physical_supported=_physical_supported(),
                    )
                    suggested_method = suggestion["method"]
                    # Physical-location methods need schema + table, not a query
                    # (backup files take both)
                    source_args = arguments.get("source") or {}
                    if suggested_method in (
                        "Physical", "Ctid", "Rowid", "Physloc", "NZDataSlice"
                    ) and source_type.strip().lower() not in BACKUP_TYPES and not (
                        source_args.get("schema") and source_args.get("table")
                    ):
                        suggested_method = "None"
                    # The changes of a table (backup_mssql read_mode) are read on one thread
                    if backup_driver_option(
                        source_args.get("connect_string"), "read_mode"
                    ) in BACKUP_MSSQL_CHANGE_READ_MODES:
                        suggested_method = "None"
                    if suggested_method != "None":
                        if "options" not in arguments:
                            arguments["options"] = {}
                        arguments["options"]["method"] = suggested_method
                        arguments["options"].setdefault("degree", 0)
                        auto_parallelism_note = (
                            f"**Auto-suggested parallelism**: `{suggested_method}` method with degree=0 (all cores). "
                            f"Rationale: {suggestion['explanation']}"
                        )

            # Validate and parse request
            request = ExportRequest(**arguments)

            # Check version compatibility
            version_warnings = check_version_compatibility(
                arguments,
                command_builder.version_detector.capabilities,
                command_builder.version_detector._detected_version,
            )

            # Secret references (FastBCP 1.8.1+): where they run
            references = _secret_references_of(arguments.get("source") or {})
            if os_type_given and os_type == "linux" and any(
                secret_store(ref) == "wincred" for ref in references
            ):
                version_warnings.append(
                    "The wincred secret store (Windows Credential Manager) is available on "
                    "Windows only: on Linux use the file, keepass or env store"
                )

            # Build command
            command = command_builder.build_command(request, config_file=config_file)

            # Format for display (with masked passwords)
            display_command = command_builder.format_command_display(command, mask=True, os_type=os_type)

            # Create explanation
            explanation = _build_export_explanation(request)

            # Build response
            response = [
                "# FastBCP Command Preview",
                "",
            ]

            if command_builder._preview_only:
                response += [
                    "**NOTE: Execution is not available** (binary not configured). "
                    "Command preview is available. "
                    "Download from https://arpe.io to enable execution.",
                    "",
                ]

            response += [
                "## What this command will do:",
                explanation,
            ]

            if auto_parallelism_note:
                response.append("")
                response.append(auto_parallelism_note)
                response.append("To override, re-call with explicit `method` and `degree` in options.")

            if references:
                response.append("")
                response.append(
                    "**Secret references** (FastBCP 1.8.1+): FastBCP reads "
                    + ", ".join(f"`{ref}`" for ref in references)
                    + " before it connects, and logs only their names; a secret that cannot be "
                    "read stops the run (exit code 1) before any connection. In PowerShell write "
                    "each reference between single quotes (`'{secret:...}'`): unquoted, `{...}` is "
                    "a script block. The execute tool passes them unchanged."
                )

            if version_warnings:
                response.append("")
                response.append("## Version Compatibility Warnings")
                for warning in version_warnings:
                    response.append(f"- {warning}")

            log_dir_str = str(log_dir) if log_dir else "(not configured)"

            response += [
                "",
                "## Command (passwords masked):",
                "```bash",
                display_command,
                "```",
                "",
                "## To execute this export:",
                "1. Review the command carefully",
                "2. Use the `fastbcp_execute_export` tool with the FULL command (not the masked version)",
                "3. Set `confirmation: true` to proceed",
                "",
                "## Security Notice:",
                "- Passwords are masked in this preview (shown as ******); a password given as a "
                "secret reference (`{secret:...}`) is shown, since it names the secret, not its value",
                "- The actual execution will use the real passwords you provided",
                "- All executions are logged (with masked passwords) to: "
                + log_dir_str,
                "",
                "## Full command for execution:",
                "```",
                join_command(command),
                "```",
            ]

            return respond("\n".join(response), {
                "status": "ok",
                "tool": "fastbcp_preview_export",
                "command": command,
                "command_string": join_command(command),
                "command_display": display_command,
                "explanation": explanation,
                "warnings": version_warnings,
                "preview_only": bool(command_builder._preview_only),
                **({"auto_parallelism": suggested_method} if auto_parallelism_note else {}),
            })

        except ValidationError as e:
            error_msg = [
                "# Validation Error",
                "",
                "The provided parameters are invalid:",
                "",
            ]
            structured_errors = []
            for error in e.errors():
                field = " -> ".join(str(x) for x in error["loc"])
                error_msg.append(f"- **{field}**: {error['msg']}")
                structured_errors.append({"field": field, "message": error["msg"]})
            tips = _suggest_next_steps(e.errors())
            if tips:
                error_msg.append("")
                error_msg.extend(tips)
            return respond("\n".join(error_msg), {
                "status": "error",
                "tool": "fastbcp_preview_export",
                "errors": structured_errors,
                "tips": tips,
            })

        except FastBCPError as e:
            return respond(f"Error: {str(e)}", {
                "status": "error",
                "tool": "fastbcp_preview_export",
                "error": str(e),
            })

    async def handle_execute_export(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_execute_export tool."""
        if command_builder is None:
            return respond(
                "Error: FastBCP server failed to initialize. Please check FASTBCP_PATH.",
                {"status": "error", "tool": "fastbcp_execute_export",
                 "error": "FastBCP server failed to initialize."},
            )

        if command_builder._preview_only:
            return respond(
                (
                    "Execution requires the FastBCP binary. "
                    "Download from https://arpe.io and set FASTBCP_PATH to enable."
                ),
                {"status": "error", "tool": "fastbcp_execute_export",
                 "error": "Binary not configured (command-builder mode).", "preview_only": True},
            )

        # Check confirmation
        if not arguments.get("confirmation", False):
            return respond(
                (
                    "# Execution Blocked\n\n"
                    "You must set `confirmation: true` to execute an export.\n"
                    "This safety mechanism ensures commands are only executed with explicit approval.\n\n"
                    "Please review the command carefully and confirm by setting:\n"
                    "```json\n"
                    '{"confirmation": true}\n'
                    "```"
                ),
                {"status": "error", "tool": "fastbcp_execute_export",
                 "error": "confirmation=true is required to execute."},
            )

        # Get command
        raw_command = arguments.get("command", "")
        if not raw_command:
            return respond(
                "Error: No command provided. Please provide the command from fastbcp_preview_export.",
                {"status": "error", "tool": "fastbcp_execute_export",
                 "error": "No command provided."},
            )

        # The command comes as the argv list or as the quoted command_string
        try:
            command = parse_command(raw_command)
        except ValueError as e:
            return respond(
                f"Error parsing command: {str(e)}",
                {"status": "error", "tool": "fastbcp_execute_export",
                 "error": f"Could not parse command: {str(e)}"},
            )

        # Execute
        try:
            logger.info("Starting FastBCP execution...")
            return_code, stdout, stderr = command_builder.execute_command(
                command, timeout=timeout, log_dir=log_dir
            )

            # Format response
            success = return_code == 0
            log_dir_str = str(log_dir) if log_dir else "(not configured)"

            response = [
                f"# FastBCP Export {'Completed' if success else 'Failed'}",
                "",
                f"**Status**: {'Success' if success else 'Failed'}",
                f"**Return Code**: {return_code}",
                f"**Log Location**: {log_dir_str}",
                "",
                "## Output:",
                "```",
                stdout if stdout else "(no output)",
                "```",
            ]

            if stderr:
                response.extend(["", "## Error Output:", "```", stderr, "```"])

            diagnostics: list[str] = []
            if not success:
                diagnostics = diagnose_cli_error(stdout or "", stderr or "", return_code)
                if diagnostics:
                    response.append("")
                    response.append("## Diagnostics:")
                    for diag in diagnostics:
                        response.append(f"- {diag}")
                else:
                    response.extend(
                        [
                            "",
                            "## Troubleshooting:",
                            "- Check database credentials and connectivity",
                            "- Verify table/schema names exist",
                            "- Check output path is writable",
                            "- Review the full log file for more information",
                        ]
                    )

            return respond("\n".join(response), {
                "status": "ok",
                "tool": "fastbcp_execute_export",
                "success": success,
                "return_code": return_code,
                "stdout": stdout or "",
                "stderr": stderr or "",
                "diagnostics": diagnostics,
                "log_dir": log_dir_str,
            })

        except FastBCPError as e:
            return respond(f"# Execution Failed\n\nError: {str(e)}", {
                "status": "error",
                "tool": "fastbcp_execute_export",
                "error": str(e),
            })

    async def handle_list_formats(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_list_formats tool."""
        formats = get_supported_formats()

        response = [
            "# Supported Formats and Sources",
            "",
            "FastBCP supports exporting from the following database systems to files:",
            "",
        ]

        # Database sources
        response.append("## Database Sources")
        response.append("")
        for source, output_formats in formats["Database Sources"].items():
            response.append(f"### {source}")
            response.append(f"Supported formats: {', '.join(output_formats)}")
            response.append("")

        # Output formats
        response.append("## Output Formats")
        response.append("")
        for fmt in formats["Output Formats"]:
            response.append(f"- `{fmt}`")
        response.append("")

        # Storage targets
        response.append("## Storage Targets")
        response.append("")
        for target in formats["Storage Targets"]:
            response.append(f"- `{target}`")
        response.append("")

        response.extend(
            [
                "## Notes:",
                "- ADBC (adbc_*) and backup (backup_mssql, backup_rman) connection types write parquet only; the other sources support all output formats",
                "- backup_mssql / backup_rman: `server` is the backup directory, `database` the backup files; methods None or Physical only",
                "- backup_mssql (1.7.5+): log backups (`.trn`) named in `database` are applied: the table as it is at the end of the last one; `ASOF(ts:...)` / `ASOF(lsn:...)` at the end of the query reads it at a point in time (1.8.1+)",
                "- `merge` is for csv, tsv, bson and binary outputs: FastBCP 1.8.1+ refuses it for parquet, json and xlsx",
                "- Secret references (FastBCP 1.8.1+): `{secret:<store>:<path>}` in place of the password of any source",
                "- IBM Informix (FastBCP 1.9+): `adbc_informix` (ArpeInformix, no Informix client), or `odbc` on an Informix server, where FastBCP writes Informix SQL",
                "- Connection types, parallel methods and the other enumerated values are case-insensitive since FastBCP 1.7; the MCP always emits the canonical spelling, which older versions require",
                "- Parallelism method availability depends on source database type",
                "- Cloud storage targets require a cloud_profile configuration",
            ]
        )

        return [TextContent(type="text", text="\n".join(response))]

    async def handle_suggest_parallelism(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_suggest_parallelism tool."""
        try:
            # Validate request
            request = ParallelismSuggestionRequest(**arguments)

            # Get suggestion
            suggestion = suggest_parallelism_method(
                request.source_type,
                request.has_numeric_key,
                request.has_identity_column,
                request.table_size_estimate,
                physical_supported=_physical_supported(),
            )

            # Recommend degree based on table size
            size = request.table_size_estimate.lower()
            if size == "small":
                suggested_degree = 1
                degree_rationale = "Small table — parallelism overhead may exceed benefit."
            elif size == "medium":
                suggested_degree = 4
                degree_rationale = "Medium table — 4 threads is a good balance."
            else:
                suggested_degree = 0
                degree_rationale = "Large table — use all CPU cores (degree=0) for maximum throughput."

            response = [
                "# Parallelism Recommendation",
                "",
                f"**Method**: `{suggestion['method']}`",
                f"**Degree**: `{suggested_degree}` — {degree_rationale}",
                "",
                "## Rationale:",
                suggestion["explanation"],
                "",
                "## Next step:",
                "Call `fastbcp_preview_export` with:",
                f"- `method`: `{suggestion['method']}`",
                f"- `degree`: `{suggested_degree}`",
            ]

            if suggestion['method'] in ("Ntile", "DataDriven", "RangeId", "Random"):
                response.append("- `distribute_key_column`: your key column name")


            return [TextContent(type="text", text="\n".join(response))]

        except ValidationError as e:
            error_msg = ["# Validation Error", ""]
            for error in e.errors():
                field = " -> ".join(str(x) for x in error["loc"])
                error_msg.append(f"- **{field}**: {error['msg']}")
            tips = _suggest_next_steps(e.errors())
            if tips:
                error_msg.append("")
                error_msg.extend(tips)
            return [TextContent(type="text", text="\n".join(error_msg))]

    async def handle_get_version(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_get_version tool."""
        if command_builder is None:
            return [
                TextContent(
                    type="text",
                    text=(
                        "Error: FastBCP server failed to initialize.\n"
                        f"Expected binary location: {fastbcp_path}\n"
                        "Please set FASTBCP_PATH environment variable correctly."
                    ),
                )
            ]

        version_info = command_builder.get_version()
        caps = version_info["capabilities"]

        response = [
            "# FastBCP Version Information",
            "",
        ]

        if version_info.get("preview_only"):
            response += [
                "**Mode**: Command builder (execution not available)",
                f"**Binary Path**: {version_info['binary_path']}",
                f"**Message**: {version_info['message']}",
                "",
                "Capabilities below are based on the latest known FastBCP version.",
                "",
            ]
        else:
            response += [
                f"**Version**: {version_info['version'] or 'Unknown'}",
                f"**Detected**: {'Yes' if version_info['detected'] else 'No'}",
                f"**Binary Path**: {version_info['binary_path']}",
                "",
            ]

        response += [
            "## Supported Source Types:",
            ", ".join(f"`{t}`" for t in caps["source_types"]),
            "",
            "## Supported Output Formats:",
            ", ".join(f"`{f}`" for f in caps["output_formats"]),
            "",
            "## Supported Parallelism Methods:",
            ", ".join(f"`{m}`" for m in caps["parallelism_methods"]),
            "",
            "## Supported Storage Targets:",
            ", ".join(f"`{t}`" for t in caps["storage_targets"]),
            "",
            "## Feature Flags:",
            f"- No Banner: {'Yes' if caps['supports_nobanner'] else 'No'}",
            f"- Version Flag: {'Yes' if caps['supports_version_flag'] else 'No'}",
            f"- Cloud Profile: {'Yes' if caps['supports_cloud_profile'] else 'No'}",
            f"- Merge: {'Yes' if caps['supports_merge'] else 'No'}",
            f"- Config File: {'Yes' if caps['supports_config_file'] else 'No'}",
            f"- Merge refused for parquet / json / xlsx: {'Yes' if caps['refuses_merge_parquet_json_xlsx'] else 'No'}",
            f"- Secret References: {'Yes' if caps['supports_secret_references'] else 'No'}",
            f"- TLS Profiles (adbc_*): {'Yes' if caps['supports_tls_profiles'] else 'No'}",
            f"- Log Backups (backup_mssql): {'Yes' if caps['supports_backup_mssql_log_backups'] else 'No'}",
            f"- Backup Point in Time (backup_mssql): {'Yes' if caps['supports_backup_mssql_point_in_time'] else 'No'}",
            f"- Log Events WHERE and Summary (backup_mssql): {'Yes' if caps['supports_backup_mssql_log_events_filter'] else 'No'}",
            f"- Random / RangeId keep NULL-key rows: {'Yes' if caps['parallel_keys_keep_null_rows'] else 'No'}",
            f"- odbc on an Informix server: {'Yes' if caps['supports_odbc_informix'] else 'No'}",
        ]

        return [TextContent(type="text", text="\n".join(response))]

    async def handle_suggest_workflow(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_suggest_workflow tool."""
        source_type = arguments.get("source_type", "").lower()
        output_format = arguments.get("output_format", "").lower()
        storage_target = arguments.get("storage_target", "local").lower()

        # Database-specific parallelism tips
        db_tips = {
            "pgsql": (
                "- **Recommended parallelism**: `Physical` (FastBCP 1.4+, resolves to Ctid; no key column needed)\n"
                "- Ctid splits the table by physical page ranges — works on any table; needs schema and table\n"
                "- Alternative: `RangeId` or `Ntile` if you have a numeric key with good distribution"
            ),
            "oraodp": (
                "- **Recommended parallelism**: `Physical` (FastBCP 1.4+, resolves to Rowid; no key column needed)\n"
                "- Rowid splits by Oracle physical rowid ranges — works on any table; needs schema and table\n"
                "- Alternative: `RangeId` or `Ntile` with a numeric/date key"
            ),
            "mssql": (
                "- **Recommended parallelism**: `RangeId` when the clustered index leads with a selective integer (e.g. `IDENTITY`)\n"
                "- Without a key: `Physical` (FastBCP 1.4+, resolves to Physloc; needs schema and table)\n"
                "- Alternative: `Ntile` with any indexed column"
            ),
            "adbc_pgsql": (
                "- **ArpePGSQL ADBC driver**: parquet output only (use `pgsql` for other formats)\n"
                "- **Recommended parallelism**: `Physical` (Ctid), as for `pgsql`"
            ),
            "adbc_oracle": (
                "- **ArpeOracle ADBC driver**: parquet output only (use `oraodp` for other formats)\n"
                "- **Recommended parallelism**: `Physical` (Rowid), as for `oraodp`\n"
                "- Oracle native network encryption is auto-detected; override with "
                "`FASTBCP_ADBC_ENCRYPTION` / `FASTBCP_ADBC_DATA_INTEGRITY`\n"
                "- FastBCP 1.4 (ArpeOracle 0.4.1): TCPS verifies the server certificate, "
                "Kerberos forwards the TGT only with `krb5_forward=true`, token/OAuth2 logons need TCPS"
            ),
            "adbc_netezza": (
                "- **ArpeNetezza ADBC driver**: parquet output only (use `nzsql` for other formats)\n"
                "- **Recommended parallelism**: `Physical` (NZDataSlice), as for `nzsql`"
            ),
            "adbc_mssql": (
                "- **ArpeMSSQL ADBC driver**: parquet output only (use `mssql` for other formats)\n"
                "- **Recommended parallelism**: `RangeId` on a good clustered key, else `Physical` (Physloc), as for `mssql`"
            ),
            "mysql": (
                "- **Recommended parallelism**: `RangeId` on the primary key\n"
                "- MySQL does not support Physical (Ctid/Rowid/Physloc)\n"
                "- Alternative: `Ntile` or `DataDriven` with a well-distributed column"
            ),
            "teradata": (
                "- **Recommended parallelism**: `DBPartition` on a PPI table, else `Ntile` or `RangeId` on a key\n"
                "- Teradata does not support Physical\n"
                "- `Timepartition` on a date column; `DataDriven` on a business column"
            ),
            "adbc_teradata": (
                "- **ArpeTeradata ADBC driver** (FastBCP 1.4+): parquet output only (use `teradata` for other formats)\n"
                "- **Recommended parallelism**: as for `teradata` (`DBPartition` on PPI tables, `Ntile`, `RangeId`); "
                "Physical is not supported\n"
                "- User/password only: trusted authentication is refused\n"
                "- Default logon uses TLS on port 443, no Teradata client needed; the legacy port 1025 "
                "(no TLS, or `SSL Mode=disable`) needs Teradata Tools and Utilities (Linux: `FASTBCP_TTU_PATH`)"
            ),
            "adbc_db2": (
                "- **ArpeDb2 ADBC driver** (FastBCP 1.7+): parquet output only, no IBM client software needed\n"
                "- Targets Db2 for LUW; Db2 for i works for queries; Db2 for z/OS is not supported yet\n"
                "- `server` is `host[:port]` (port 50000 by default); `database` (the Db2 database name) is required\n"
                "- User/password only: trusted authentication is refused. TLS is off by default: give the SSL port "
                "and `SSL Mode=verify-full;SSL Root Cert=...` in `connect_string`\n"
                "- **Recommended parallelism**: `DBPartition` on a range-partitioned table (Db2 for LUW; falls back "
                "to `None` on Db2 for i or a table that is not range partitioned), else `Ntile` or `RangeId` on a key. "
                "Physical is not supported"
            ),
            "adbc_informix": (
                "- **ArpeInformix ADBC driver** (FastBCP 1.9+, ArpeInformix 0.3.1): parquet output only, no Informix "
                "client needed (native DRDA); Informix 12.10, 14.10 and 15\n"
                "- `server` is `host[:port]` of the DRDA listener (`drsoctcp` in `sqlhosts`, port 9089 by default), not "
                "the SQLI one (9088 by convention); `database` is required, with or without transaction logging\n"
                "- User/password only: trusted authentication is refused. TLS is off by default and implicit, on a "
                "`drsocssl` listener of its own: `SSL Mode=verify-full;SSL Root Cert=...` in `connect_string` (or "
                "`adbc.arpeinformix.sslmode`); a strict `FASTBCP_SOURCE_STRICT_SECURITY` profile needs that listener\n"
                "- **Recommended parallelism**: `RangeId` or `Ntile` on an integer key, else `DataDriven` or "
                "`Timepartition`; `Random` too. Physical is refused; DBPartition falls back to `None` with a warning\n"
                "- The query may use `SELECT [SKIP n] [FIRST n | LIMIT n]`: with a parallel method the limit applies to "
                "each chunk. `FOR READ ONLY` / `FOR UPDATE` are refused\n"
                "- A query that reads an `INTERVAL` next to a `CLOB`, `BLOB`, `JSON` or `BSON` column: the driver reads "
                "the intervals as text so they come out whole, and the server may run the query twice (one that sorts "
                "many rows can take twice as long)\n"
                "- Parquet types: INTERVAL YEAR TO MONTH -> VARCHAR (`1-02`), INTERVAL DAY TO SECOND -> BIGINT "
                "(microseconds), DATETIME -> TIMESTAMP, JSON / CLOB / LVARCHAR -> VARCHAR, BSON -> BLOB"
            ),
            "odbc": (
                "- `odbc` needs a DSN or a connection string. When the driver reports a Db2, Oracle or (FastBCP 1.9+) "
                "Informix DBMS, FastBCP parses the query with that dialect\n"
                "- **Informix server** (1.9+): the parallel methods are written in Informix SQL (Random, Ntile, "
                "DataDriven, Timepartition work); with IBM's Db2 ODBC/CLI driver FastBCP adds `Patch2=15` to the "
                "connection string (else DECIMAL / MONEY values are read multiplied by 10^scale on a Windows whose "
                "decimal separator is `,`) and writes the table name unquoted. Prefer `adbc_informix` (no client, "
                "faster)\n"
                "- Every `odbc` source writes `DATE` columns as Parquet `TIMESTAMP`\n"
                "- Physical is refused: FastBCP cannot identify the engine behind odbc"
            ),
            "backup_mssql": (
                "- **SQL Server backup files** (FastBCP 1.5+, ArpeMSBackup): read `.bak` files without restoring them, "
                "no SQL Server needed; parquet output only\n"
                "- `server` is the directory of the backups; `database` names the files: a name, a pattern "
                "(`tpch_*.bak`) or a `;`-separated list, striped sets and a full backup with its differentials "
                "(1.6.7+) included; since 1.7.5, paths and `**` as for `backup_rman`\n"
                "- **Log backups** (1.7.5+): add the `.trn` files to `database` (`sales_full.bak;sales_log_*.trn`): "
                "the table is read as it is at the end of the last log backup. A pattern such as `*` applies the "
                "`.trn` files it matches: `*.bak` reads without the log. `FASTBCP_APPLY_SOURCEDB_LOGS=true` "
                "applies the log the `.bak` files hold; `adbc.arpemsbackup.restore_log=true|false` in "
                "`connect_string` (1.7.4+) wins over both. What cannot be replayed (a transaction still open at the "
                "end of the log, a bulk load under `BULK_LOGGED`, the log of a TDE database) fails the export, "
                "naming it\n"
                "- **Point in time** (1.8.1+): end the query with `ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff])` (local time "
                "of the SQL Server) or `ASOF(lsn:<lsn>)`, e.g. `SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)`, "
                "with the full backup and every log backup up to the point in `database`. FULL recovery model; not "
                "for the log of a TDE database nor In-Memory OLTP tables. One point per read: refused with "
                "`adbc.arpemsbackup.restore_point` or `restore_log=false` in `connect_string`, and with "
                "`FASTBCP_APPLY_SOURCEDB_LOGS=false`\n"
                "- **Changes of a table** (1.7.3+), for incremental loads: `adbc.arpemsbackup.read_mode` = "
                "`changes`, `net_changes` or `deletes` in `connect_string`, with `adbc.arpemsbackup.path` and "
                "`adbc.arpemsbackup.file` there too (`server` and `database` empty); method `None`; the table needs "
                "a primary key; keep the highest `__commit_lsn` for the next run\n"
                "- No login: encrypted or TDE backups (1.6.6+) take the certificate's private key file in `user` "
                "and its password in `password`\n"
                "- **Log events**: `query` = `SELECT * FROM arpemsbackup.log_events`, one row per event read from the log "
                "(DELETE, TRUNCATE, ...: `action`, `schema_name`, `table_name`, `object_id`, `rows`, `commit_time`, "
                "`commit_lsn`, ...). FastBCP 1.9+: streamed, with a `WHERE` applied in the driver (`commit_time` =, >, >=, "
                "<, <= or `BETWEEN 'a' AND 'b'`; `action`, `schema_name`, `table_name`, `object_id` = or `IN`; joined by "
                "`AND`; any other `WHERE` is refused), read with `.trn` files in `database` too, and "
                "`arpemsbackup.log_events_summary` (events per time bucket, `adbc.arpemsbackup.events_bucket_seconds`, "
                "60 by default, action and table)\n"
                "- **Parallelism**: `Physical` (resolves to Pages; with schema and table, or with a query) or `None`; no other method\n"
                "- `query` is limited to `SELECT * | col1, col2, ... FROM [schema.]table`, with `ASOF(...)` from 1.8.1 "
                "(no `WHERE`, except on `arpemsbackup.log_events` from 1.9)\n"
                "- `FASTBCP_BACKUP_RESTORE_POINT=full` reads the last full backup only (1.8.1+ also `set:<id>`, "
                "`asof:<time>`, `lsn:<lsn>` and `ts:<time>`; `ASOF(...)` in the query wins over it), "
                "`FASTBCP_BACKUP_RESTORE_MODE=best_effort` skips a backup that cannot be used (1.6.7+); "
                "`FASTBCP_INDEX_DIR` for an account without a usable home"
            ),
            "backup_rman": (
                "- **Oracle RMAN backup sets** (FastBCP 1.6+, ArpeOraBackup): no Oracle, no restore; parquet output only\n"
                "- `server` is the directory of the backup pieces; `database` names the pieces, separated by `;` "
                "(`full_*`); since 1.6.8, paths and `**` too (`l0/*;l1/**`, `**`) for incremental chains\n"
                "- No credentials: `user`, `password` and trusted authentication are not used; encrypted backup "
                "sets are refused\n"
                "- **Parallelism**: `Physical` (resolves to Pages; with schema and table, or with a query) or `None`; no other method\n"
                "- Point-in-time reads (`ASOF`) are for `backup_mssql` only\n"
                "- `query` is limited to `SELECT * | col1, col2, ... FROM [[container.]owner.]table`\n"
                "- `FASTBCP_BACKUP_RESTORE_POINT=full` reads the level 0 only, "
                "`FASTBCP_BACKUP_RESTORE_MODE=best_effort` skips a backup that cannot be used (1.6.8+); "
                "`FASTBCP_INDEX_DIR` for an account without a usable home"
            ),
        }

        db_tip = db_tips.get(source_type, (
            "- Call `fastbcp_info` with action='parallelism' with your table characteristics for a specific recommendation"
        ))

        if source_type.startswith("adbc_"):
            db_tip += (
                "\n- **TLS profile** (FastBCP 1.8.1+): `FASTBCP_SOURCE_STRICT_SECURITY` = `default`, `pqc`, `cnsa2` or "
                "`cnsa1`, on the `adbc_*` types only. A `tls_profile` in `connect_string` wins; when neither is set, "
                "`ARPEIO_ADBC_TLS_PROFILE` applies"
            )
            if source_type == "adbc_mssql":
                db_tip += (
                    ". With `pqc` or `cnsa2`, `adbc_mssql` uses strict encryption (TDS 8.0) with a verified certificate"
                )

        # Format-specific tips
        format_tips = {
            "parquet": "- Parquet is columnar and highly compressed — ideal for analytics and cloud storage",
            "csv": "- CSV is universally compatible — consider setting delimiter, encoding, and quote character",
            "tsv": "- TSV uses tab delimiters — good for data with commas in values",
            "json": "- JSON output produces one JSON object per line (JSONL format)",
            "avro": "- Avro includes schema in the file — good for schema evolution workflows",
        }

        format_tip = format_tips.get(output_format, "")

        # Cloud storage tips
        cloud_tips = ""
        if storage_target != "local":
            cloud_tips = (
                f"\n### Cloud Storage ({storage_target})\n"
                f"- Set up a `cloud_profile` in your FastBCP configuration\n"
                f"- The profile contains credentials for {storage_target} access\n"
                f"- Pass `cloud_profile` in the options when building the export command"
            )

        response = [
            "# FastBCP Export Workflow",
            "",
            f"**Source**: {source_type} → **Format**: {output_format} → **Target**: {storage_target}",
            "",
            "## Step-by-Step",
            "",
            f"### 1. Discover capabilities",
            f"Call `fastbcp_info` with action='formats' to confirm `{source_type}` and `{output_format}` are supported.",
            "",
            f"### 2. Choose parallelism method",
            f"Call `fastbcp_info` with action='parallelism' with your table characteristics.",
            "",
            db_tip,
            "",
            f"### 3. Preview the command",
            f"Call `fastbcp_preview_export` with your source, output, and options. It validates your database parameters while building the command.",
            "",
            format_tip,
            "",
            "**Passwords: secret references (FastBCP 1.8.1+)**",
            "- Give `password` as `{secret:<store>:<path>}` (or `{secret:<path>}`, default store `wincred` on Windows, "
            "`file` on Linux): FastBCP reads the secret before connecting and logs only its name. Older versions take "
            "the reference literally as the password",
            "- Stores: `env` (an environment variable of the FastBCP process), `wincred` (Windows Credential Manager "
            "generic credential, Windows only), `keepass` (`Group/Sub/Title` or `uuid:<UUID>` in a KeePass database), "
            "`file` (a file of `$CREDENTIALS_DIRECTORY`, else `/run/secrets`)",
            "- In a `connect_string`: the whole value of any key (`Password={secret:...}`), or the password of the user "
            "in a `uri=`. A reference in `password` is refused when there is a `connect_string`. The credentials of the "
            "cloud storage do not take references",
            "- Settings: the `Secrets` section of the settings file, or `FASTBCP_SECRETS_STORE`, "
            "`FASTBCP_SECRETS_KEEPASS_FILE`, `FASTBCP_SECRETS_KEEPASS_KEY`, `FASTBCP_SECRETS_KEEPASS_PASSWORD` and "
            "`FASTBCP_SECRETS_FILE_DIR`",
            "- PowerShell: write the reference between single quotes (`'{secret:...}'`)",
            *(
                ["- `oraodp`: a secret holding both `'` and `\"` cannot be written in its connection string"]
                if source_type == "oraodp" else []
            ),
            "",
            f"### 4. Execute",
            f"Call `fastbcp_execute_export` with the command from the preview.",
            "",
        ]

        if cloud_tips:
            response.append(cloud_tips)

        return [TextContent(type="text", text="\n".join(response))]

    # --- Dispatcher ---

    async def handle_info(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle fastbcp_info tool — dispatch based on action parameter."""
        action = arguments.get("action", "")
        if action == "formats":
            return await handle_list_formats(arguments)
        elif action == "parallelism":
            return await handle_suggest_parallelism(arguments)
        elif action == "workflow":
            return await handle_suggest_workflow(arguments)
        elif action == "version":
            return await handle_get_version(arguments)
        else:
            return [TextContent(
                type="text",
                text=f"Unknown action '{action}'. Valid actions: formats, parallelism, workflow, version.",
            )]

    async def handle_call(name: str, arguments: Dict[str, Any]):
        """Route tool calls to the appropriate handler.

        Args:
            name: Tool name
            arguments: Tool arguments

        Returns:
            List of TextContent, or None if the tool name is not handled.
        """
        if name == "fastbcp_preview_export":
            return await handle_preview_export(arguments)
        elif name == "fastbcp_execute_export":
            return await handle_execute_export(arguments)
        elif name == "fastbcp_info":
            return await handle_info(arguments)
        return None  # not our tool

    return tools, handle_call
