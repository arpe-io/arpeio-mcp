"""
LakeXpress MCP tool definitions and handlers.

This module defines the MCP tools for LakeXpress and their handler functions,
extracted from the original server.py for use in the unified arpeio-mcp server.
"""

import json
import logging
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from mcp.types import Tool, ToolAnnotations, TextContent
from pydantic import ValidationError

from .validators import (
    LakeXpressRequest,
    CommandType,
    CompressionType,
    ErrorAction,
    LogLevel,
    LogDatabaseType,
    PublishMethod,
    PublishTarget,
    CleanupStatus,
    SourceDatabaseType,
    StorageBackend,
)
from .command_builder import (
    CommandBuilder,
    LakeXpressError,
    get_supported_capabilities,
    suggest_workflow,
)
from .version import check_version_compatibility
from src.base.error_patterns import diagnose_cli_error
from src.base.command_line import command_input_schema, join_command, parse_command
from src.base.structured import make_output_schema, respond


logger = logging.getLogger(__name__)


# Structured-output schemas shared by the preview and execute tools. Only `status`
# is required (see make_output_schema), so success and error payloads both validate.
PREVIEW_OUTPUT_SCHEMA = make_output_schema({
    "command": {
        "type": "array",
        "items": {"type": "string"},
        "description": "Full CLI argv, ready to hand to the execute tool.",
    },
    "command_string": {
        "type": "string",
        "description": "The argv quoted into one string (POSIX shell quoting), accepted as-is by the execute tool.",
    },
    "command_display": {
        "type": "string",
        "description": "The command formatted for display, safe to show the user.",
    },
    "explanation": {"type": "string", "description": "Human-readable summary of what the command does."},
    "warnings": {"type": "array", "items": {"type": "string"}, "description": "Version-compatibility warnings."},
    "preview_only": {"type": "boolean", "description": "True when no binary is configured (execution unavailable)."},
    "command_type": {"type": "string", "description": "Which LakeXpress sub-command was built."},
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
    for error in errors:
        error_fields.update(str(x) for x in error["loc"])

    if "command" in error_fields:
        tips.append("Tip: Use `lakexpress_info` with action='capabilities' to see supported commands.")
    if "auth_file" in error_fields or "log_db_auth_id" in error_fields:
        tips.append("Tip: Use `lakexpress_info` with action='workflow' to see the required parameters for each command.")

    return tips


def create_tools(command_builder: CommandBuilder, config: dict) -> Tuple[List[Tool], Callable]:
    """Create LakeXpress MCP tools and their handler function.

    Args:
        command_builder: Initialized LakeXpress CommandBuilder instance
        config: Configuration dict with keys: timeout, log_dir, path, fastbcp_dir_path

    Returns:
        Tuple of (tools_list, handle_call_async_function)
    """
    timeout = config.get("timeout", 3600)
    log_dir = Path(config.get("log_dir", "./logs"))
    binary_path = config.get("path", "./LakeXpress")
    fastbcp_dir_path = config.get("fastbcp_dir_path", "")

    tools = [
        Tool(
            name="lakexpress_preview_command",
            description=(
                "Build and preview a LakeXpress CLI command WITHOUT executing it. "
                "Call this after `lakexpress_info` with action='workflow' to build each command in the recommended sequence. "
                "Shows the exact command that will be run. "
                "Does NOT execute the command or validate connections. "
                "After reviewing, pass the command to lakexpress_execute_command."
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
                    "command": {
                        "type": "string",
                        "enum": [e.value for e in CommandType],
                        "description": (
                            "The LakeXpress command to run. "
                            "logdb_init/lxdb_init: initialize databases. "
                            "config_create: set up sync configuration. "
                            "sync/sync_export/sync_publish: execute pipeline steps. "
                            "sync_reset_partition: mark tags for reload by the next sync (0.7.1+). "
                            "run: full pipeline execution. "
                            "status: check pipeline status. "
                            "cleanup: remove completed data."
                        ),
                    },
                    "logdb_init": {
                        "type": "object",
                        "description": "Initialize the log database schema. Creates required tables for sync management.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "logdb_drop": {
                        "type": "object",
                        "description": "Drop the log database schema. WARNING: permanently deletes all sync history and configuration.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "logdb_truncate": {
                        "type": "object",
                        "description": "Clear all data from the log database while keeping the schema.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "Truncate only data for this sync_id",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "logdb_locks": {
                        "type": "object",
                        "description": "Show currently locked tables in the log database.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "Show locks for this sync_id only",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "logdb_release_locks": {
                        "type": "object",
                        "description": "Release stale or stuck table locks in the log database.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "max_age_hours": {
                                "type": "integer",
                                "description": "Release locks older than this many hours",
                            },
                            "table_id": {
                                "type": "string",
                                "description": "Release lock for a specific table ID",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "lxdb_init": {
                        "type": "object",
                        "description": "Initialize the log database schema (0.3.0+ replacement for logdb_init).",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "lxdb_drop": {
                        "type": "object",
                        "description": "Drop the log database schema (0.3.0+ replacement for logdb_drop). WARNING: permanently deletes all sync history.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "lxdb_truncate": {
                        "type": "object",
                        "description": "Clear all data from the log database while keeping the schema (0.3.0+ replacement for logdb_truncate).",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "Truncate only data for this sync_id",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "lxdb_locks": {
                        "type": "object",
                        "description": "Show currently locked tables in the log database (0.3.0+ replacement for logdb_locks).",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "Show locks for this sync_id only",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "lxdb_release_locks": {
                        "type": "object",
                        "description": "Release stale or stuck table locks (0.3.0+ replacement for logdb_release_locks).",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "max_age_hours": {
                                "type": "integer",
                                "description": "Release locks older than this many hours",
                            },
                            "table_id": {
                                "type": "string",
                                "description": "Release lock for a specific table ID",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "config_create": {
                        "type": "object",
                        "description": (
                            "Create a new sync configuration. Requires source DB credentials "
                            "and either output_dir (local) or target_storage_id (cloud). "
                            "Add publish_target for data lake publishing."
                        ),
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "source_db_auth_id": {
                                "type": "string",
                                "description": "Source database credential ID",
                            },
                            "source_db_name": {
                                "type": "string",
                                "description": "Source database name. Recommended: always specify explicitly to avoid relying on the credential default",
                            },
                            "source_schema_name": {
                                "type": "string",
                                "description": "Source schema(s), comma-separated. Supports wildcards (e.g., 'tpch_%'). If omitted, all schemas are exported",
                            },
                            "include": {
                                "type": "string",
                                "description": "Table include patterns",
                            },
                            "exclude": {
                                "type": "string",
                                "description": "Table exclude patterns",
                            },
                            "min_rows": {"type": "integer"},
                            "max_rows": {"type": "integer"},
                            "incremental_table": {
                                "type": "array",
                                "items": {"type": "string"},
                                "description": "Incremental table configs. Format: 'schema.table:column:type[:i|:e][@start][!strategy]'",
                            },
                            "incremental_safety_lag": {
                                "type": "integer",
                                "description": "Safety lag in seconds for incremental exports",
                            },
                            "incremental_partition_config": {
                                "type": "array",
                                "items": {"type": "string"},
                                "description": "Partition-level incremental tables: one watermark per value of a column, for example per historian tag (LakeXpress 0.7.1+, SQL Server source, publish to Snowflake only). One string per table: 'table=dbo.History;partition_column=TagName;partition_source=tags.csv;column=DateTime;type=datetime;start=2026-01-01'. To read the tags from a table, replace partition_source with partition_source_table=[database.]schema.table",
                            },
                            "incremental_partition_safety_lag": {
                                "type": "integer",
                                "minimum": 0,
                                "description": "Partition-level tables: the upper bound of a sync is the clock of the source minus this many seconds (default 300)",
                            },
                            "incremental_partition_tz_value": {
                                "type": "string",
                                "enum": ["UTC", "LOCAL"],
                                "description": "Partition-level tables: must match the times in the watermark column, UTC (default) or LOCAL (time of the server). The wrong value skips rows: ask the user",
                            },
                            "incremental_partition_tz_column": {
                                "type": "string",
                                "description": "Partition-level tables: time zone column to filter on incremental_partition_tz_value, for example wwTimeZone (default none)",
                            },
                            "output_dir": {
                                "type": "string",
                                "description": "Local output directory. Mutually exclusive with target_storage_id",
                            },
                            "target_storage_id": {
                                "type": "string",
                                "description": "Cloud storage credential ID. Mutually exclusive with output_dir",
                            },
                            "sub_path": {
                                "type": "string",
                                "description": "Sub-path within the storage location",
                            },
                            "fastbcp_dir_path": {
                                "type": "string",
                                "description": "Path to FastBCP binary directory (auto-filled from FASTBCP_DIR_PATH env var if not set)",
                            },
                            "fastbcp_p": {
                                "type": "integer",
                                "minimum": -1023,
                                "maximum": 1023,
                                "description": (
                                    "FastBCP parallel degree of the tables above large_table_threshold: "
                                    "1 for one stream (default), 2 to 1023 for a fixed number of streams. "
                                    "0 (every core of the machine) and -N (the cores divided by N) need "
                                    "LakeXpress 0.6.16+; earlier versions run any value below 2 on one stream. "
                                    "With n_jobs above 1, a degree of 0 or below can ask for more streams than there are cores"
                                ),
                            },
                            "n_jobs": {
                                "type": "integer",
                                "description": "Number of concurrent table exports",
                            },
                            "publish_n_jobs": {
                                "type": "integer",
                                "minimum": 1,
                                "maximum": 256,
                                "description": (
                                    "Number of tables published at the same time (LakeXpress 0.7.0+, default: n_jobs). "
                                    "Used only by the per-table publish of sync on Snowflake, one Snowflake connection per job; "
                                    "no effect on the other targets, sync[publish] and run"
                                ),
                            },
                            "parquet_row_group_size": {
                                "type": "integer",
                                "minimum": 1,
                                "maximum": 100000000,
                                "description": (
                                    "Rows per Parquet row group (LakeXpress 0.7.0+), saved with the sync. "
                                    "Without it, the FASTBCP_RGSIZE environment variable applies when exported, else the FastBCP default"
                                ),
                            },
                            "compression_type": {
                                "type": "string",
                                "enum": [e.value for e in CompressionType],
                                "description": (
                                    "Parquet compression type. Lz4Raw (LakeXpress 0.6.16+) is the Parquet "
                                    "LZ4_RAW codec; Lz4 is the older, deprecated LZ4 framing, which DuckDB "
                                    "(MotherDuck, DuckLake) refuses to read: prefer Lz4Raw, Zstd or Snappy"
                                ),
                            },
                            "large_table_threshold": {
                                "type": "integer",
                                "description": "Row count threshold for large table handling",
                            },
                            "fastbcp_table_config": {
                                "type": "string",
                                "description": (
                                    "Per-table parallelism override. This is how you configure parallelism methods "
                                    "(None, Physical, Ntile, RangeId, Random, DataDriven, Timepartition, DBPartition) in LakeXpress. "
                                    "Physical (LakeXpress 0.6.14+) splits by physical row location (PostgreSQL, SQL Server, Oracle, Netezza); "
                                    "before 0.6.14 use the older names Ctid, Rowid and Physloc, which are still accepted, and LakeXpress 0.6.16+ sends them as Physical. "
                                    "'SCHEMA.TABLE:None::1' keeps a table on one stream. "
                                    "DataDriven and Timepartition fail on LakeXpress 0.6.11 to 0.6.14 (fixed in 0.6.15). "
                                    "Format: 'schema.table:method:key:degree[;...]'. "
                                    "Example: 'dbo.orders:Timepartition:o_orderdate:16;dbo.lineitem:Ntile:l_orderkey:8'. "
                                    "LakeXpress does NOT have --parallelmethod or --parallelkey flags — use this parameter instead."
                                ),
                            },
                            "publish_target": {
                                "type": "string",
                                "description": "Publish target credential ID. Required when publish_method is set",
                            },
                            "publish_method": {
                                "type": "string",
                                "enum": [e.value for e in PublishMethod],
                                "description": "Publish method: 'external' (external tables) or 'internal' (loaded tables). Requires publish_target",
                            },
                            "publish_database_name": {
                                "type": "string",
                                "description": "Database name for publishing",
                            },
                            "publish_schema_pattern": {
                                "type": "string",
                                "description": "Schema naming pattern for publishing. Supports placeholders: {schema}, {subpath}, {date}",
                            },
                            "publish_table_pattern": {
                                "type": "string",
                                "description": "Table naming pattern for publishing. Supports placeholders: {schema}, {table}",
                            },
                            "no_views": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable view creation when publishing external tables",
                            },
                            "pk_constraints": {
                                "type": "boolean",
                                "default": False,
                                "description": "Enable primary key constraints when publishing",
                            },
                            "unbounded_number_type": {
                                "type": "string",
                                "enum": ["decimal", "varchar", "decimal_strict"],
                                "description": "Oracle source published to Snowflake (0.6.5+): type of a NUMBER declared without precision. decimal (default): NUMBER(38,18), digits beyond the 18th decimal place are rounded. varchar: VARCHAR, every digit kept (exact with \"use_adbc\": true on the source). decimal_strict: NUMBER(38,18), the export fails on a value that does not fit; needs \"use_adbc\": true. varchar and decimal_strict need a Snowflake publish_target",
                            },
                            "generate_metadata": {
                                "type": "boolean",
                                "default": False,
                                "description": "Generate CDM metadata files",
                            },
                            "manifest_name": {
                                "type": "string",
                                "description": "Manifest file name for metadata",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "Custom sync ID (1-64 chars, alphanumeric/underscore/hyphen)",
                            },
                            "error_action": {
                                "type": "string",
                                "enum": [e.value for e in ErrorAction],
                                "description": "Action on table export error: fail (stop on first error) or continue (log errors and continue)",
                            },
                            "env_name": {
                                "type": "string",
                                "description": "Environment name for configuration isolation",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                        },
                        "required": [
                            "auth_file",
                            "log_db_auth_id",
                            "source_db_auth_id",
                        ],
                    },
                    "config_delete": {
                        "type": "object",
                        "description": "Delete a sync configuration.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "The sync_id to delete",
                            },
                            "confirm": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id", "sync_id"],
                    },
                    "config_list": {
                        "type": "object",
                        "description": "List all sync configurations.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "env_name": {
                                "type": "string",
                                "description": "Environment name for configuration isolation",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "sync": {
                        "type": "object",
                        "description": "Run a full sync (export + publish). Exports data and publishes if configured.",
                        "properties": {
                            "sync_id": {
                                "type": "string",
                                "description": "The sync_id to execute. If omitted, uses the last created config",
                            },
                            "resume": {
                                "type": "boolean",
                                "default": False,
                                "description": "Resume an incomplete or failed run: the latest one, or run_id. Exits 45 when there is nothing to resume (0.7.0+)",
                            },
                            "force": {
                                "type": "boolean",
                                "default": False,
                                "description": (
                                    "Only with resume (LakeXpress 0.7.0+): take over a run still marked running because its process "
                                    "crashed or was killed. Its unfinished exports run again. Never use it while another process "
                                    "is running this run: ask the user first"
                                ),
                            },
                            "run_id": {
                                "type": "string",
                                "description": "Specific run_id to resume",
                            },
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "fastbcp_dir_path": {
                                "type": "string",
                                "description": "Path to FastBCP binary directory (auto-filled from FASTBCP_DIR_PATH env var if not set)",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "quiet_fbcp": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress FastBCP console output (requires LakeXpress 0.2.9+)",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                            "env_name": {
                                "type": "string",
                                "description": "Environment name for configuration isolation (0.3.0+)",
                            },
                        },
                    },
                    "sync_export": {
                        "type": "object",
                        "description": "Run export-only sync (no publish). Exports data to local or cloud storage.",
                        "properties": {
                            "sync_id": {
                                "type": "string",
                                "description": "The sync_id to export. If omitted, uses the last created config",
                            },
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "fastbcp_dir_path": {
                                "type": "string",
                                "description": "Path to FastBCP binary directory (auto-filled from FASTBCP_DIR_PATH env var if not set)",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "quiet_fbcp": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress FastBCP console output (requires LakeXpress 0.2.9+)",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                            "env_name": {
                                "type": "string",
                                "description": "Environment name for configuration isolation (0.3.0+)",
                            },
                        },
                    },
                    "sync_reset_partition": {
                        "type": "object",
                        "description": "Mark tags of a partition-level table for reload (LakeXpress 0.7.1+). It only writes marks: the next sync exports these tags again from start and replaces their rows. Give partition_values or all_partitions.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "The sync_id of the table",
                            },
                            "table": {
                                "type": "string",
                                "description": "Partition-level table, as schema.table",
                            },
                            "partition_values": {
                                "type": "string",
                                "description": "Comma-separated tags, compared exactly. A tag that holds a comma needs all_partitions",
                            },
                            "all_partitions": {
                                "type": "boolean",
                                "default": False,
                                "description": "Every tag of the table, for example after its Snowflake table was dropped",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id", "sync_id", "table"],
                    },
                    "sync_publish": {
                        "type": "object",
                        "description": "Run publish-only sync. Publishes previously exported data to the configured target.",
                        "properties": {
                            "sync_id": {
                                "type": "string",
                                "description": "The sync_id to publish. If omitted, uses the last created config",
                            },
                            "run_id": {
                                "type": "string",
                                "description": "Specific run_id to publish",
                            },
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                            "env_name": {
                                "type": "string",
                                "description": "Environment name for configuration isolation (0.3.0+)",
                            },
                        },
                    },
                    "run": {
                        "type": "object",
                        "description": "Run a multi-step pipeline from a YAML config file.",
                        "properties": {
                            "config": {
                                "type": "string",
                                "description": "Path to YAML config file",
                            },
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                            "license": {
                                "type": "string",
                                "description": "License text, passed with --license (0.3.0+). For a license file, use license_file",
                            },
                            "license_file": {
                                "type": "string",
                                "description": "Path to the license file, passed with --license_file. LakeXpress 0.6.0+ needs a license; without license or license_file it looks in LAKEXPRESS_LICENSE, ~/.lakexpress/license.lic, %APPDATA%\\LakeXpress\\license.lic and ./license.lic",
                            },
                            "env_name": {
                                "type": "string",
                                "description": "Environment name for configuration isolation (0.3.0+)",
                            },
                        },
                        "required": ["config"],
                    },
                    "status": {
                        "type": "object",
                        "description": "Show sync run status and history.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "Show runs for this sync configuration",
                            },
                            "run_id": {
                                "type": "string",
                                "description": "Show details for a specific run",
                            },
                            "verbose": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id"],
                    },
                    "cleanup": {
                        "type": "object",
                        "description": "Clean up old or failed sync runs.",
                        "properties": {
                            "auth_file": {
                                "type": "string",
                                "description": "Path to authentication/credentials JSON file",
                            },
                            "log_db_auth_id": {
                                "type": "string",
                                "description": "Log database credential ID",
                            },
                            "sync_id": {
                                "type": "string",
                                "description": "The sync_id to clean up",
                            },
                            "older_than": {
                                "type": "string",
                                "description": "Duration filter, e.g., 7d, 24h, 30m",
                            },
                            "status": {
                                "type": "string",
                                "enum": [e.value for e in CleanupStatus],
                                "description": "Only delete runs with this status",
                            },
                            "dry_run": {"type": "boolean", "default": False},
                            "log_level": {
                                "type": "string",
                                "enum": [e.value for e in LogLevel],
                                "description": "Logging verbosity level. From LakeXpress 0.6.16, DEBUG also makes FastBCP log at Debug level (the queries it sends to the source)",
                            },
                            "log_dir": {
                                "type": "string",
                                "description": "Directory for log files",
                            },
                            "no_progress": {
                                "type": "boolean",
                                "default": False,
                                "description": "Disable progress bar display",
                            },
                            "no_banner": {
                                "type": "boolean",
                                "default": False,
                                "description": "Suppress the startup banner",
                            },
                        },
                        "required": ["auth_file", "log_db_auth_id", "sync_id"],
                    },
                    "os_type": {
                        "type": "string",
                        "enum": ["linux", "windows"],
                        "description": "Target operating system for command formatting",
                        "default": "linux",
                    },
                },
                "required": ["command"],
            },
        ),
        Tool(
            name="lakexpress_execute_command",
            description=(
                "Execute a LakeXpress command that was previously built by lakexpress_preview_command. "
                "Requires confirmation=true as a safety gate. "
                "The command must come from a prior lakexpress_preview_command call. "
                "Will fail if the LakeXpress binary is not installed."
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
                    "command": command_input_schema("lakexpress_preview_command"),
                    "confirmation": {
                        "type": "boolean",
                        "description": "Safety gate: must be true to execute. Set to true only after the user has reviewed the previewed command.",
                    },
                },
                "required": ["command", "confirmation"],
            },
        ),
        Tool(
            name="lakexpress_info",
            description=(
                "Get information about LakeXpress capabilities, workflow guidance, "
                "or binary version. Use `action` to select what information you need. "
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
                        "enum": ["capabilities", "workflow", "version"],
                        "description": (
                            "What information to retrieve. "
                            "capabilities: list supported source databases, log databases, storage backends, and publish targets. "
                            "workflow: get the recommended command sequence for a specific use case (requires source_type, destination). "
                            "version: report installed binary version and capabilities."
                        ),
                    },
                    "source_type": {
                        "type": "string",
                        "enum": [e.value for e in SourceDatabaseType],
                        "description": "Source database type (required for action=workflow)",
                    },
                    "destination": {
                        "type": "string",
                        "enum": [e.value for e in StorageBackend],
                        "description": "Storage backend (required for action=workflow)",
                    },
                    "publish_target": {
                        "type": "string",
                        "enum": [e.value for e in PublishTarget],
                        "description": "Optional publish target (for action=workflow)",
                    },
                },
                "required": ["action"],
            },
        ),
    ]

    # --- Handler functions ---

    async def handle_preview_command(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle lakexpress_preview_command tool."""
        if command_builder is None:
            return respond(
                (
                    "Error: LakeXpress server failed to initialize.\n"
                    f"Expected binary location: {binary_path}\n"
                    "Please set LAKEXPRESS_PATH environment variable correctly."
                ),
                {
                    "status": "error",
                    "tool": "lakexpress_preview_command",
                    "error": "LakeXpress server failed to initialize.",
                },
            )

        try:
            # Extract os_type before passing to LakeXpressRequest (not part of the model)
            os_type = arguments.pop("os_type", "linux")

            # Auto-fill fastbcp_dir_path from env var if not explicitly provided
            if fastbcp_dir_path:
                for key in ("config_create", "sync", "sync_export"):
                    sub = arguments.get(key)
                    if sub is not None and not sub.get("fastbcp_dir_path"):
                        sub["fastbcp_dir_path"] = fastbcp_dir_path

            # Validate and parse request
            request = LakeXpressRequest(**arguments)

            # Check version compatibility
            cmd_type = arguments.get("command", "")
            cmd_params = arguments.get(cmd_type, {}) or {}
            version_warnings = check_version_compatibility(
                cmd_type,
                cmd_params,
                command_builder.version_detector.capabilities,
                command_builder.version_detector._detected_version,
            )

            # Build command
            command = command_builder.build_command(request)

            # Format for display
            display_command = command_builder.format_command_display(command, os_type=os_type)

            # Create explanation
            explanation = _build_command_explanation(request)

            # Build response
            response = [
                "# LakeXpress Command Preview",
                "",
            ]

            if command_builder.preview_only:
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

            if version_warnings:
                response.append("")
                response.append("## Version Compatibility Warnings")
                for warning in version_warnings:
                    response.append(f"- {warning}")

            response += [
                "",
                "## Command:",
                "```bash",
                display_command,
                "```",
                "",
                "## To execute this command:",
                "1. Review the command carefully",
                "2. Use the `lakexpress_execute_command` tool with the FULL command",
                "3. Set `confirmation: true` to proceed",
                "",
                "## Full command for execution:",
                "```",
                join_command(command),
                "```",
            ]

            return respond("\n".join(response), {
                "status": "ok",
                "tool": "lakexpress_preview_command",
                "command": command,
                "command_string": join_command(command),
                "command_display": display_command,
                "explanation": explanation,
                "warnings": version_warnings,
                "preview_only": bool(command_builder.preview_only),
                "command_type": cmd_type,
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
                "tool": "lakexpress_preview_command",
                "errors": structured_errors,
                "tips": tips,
            })

        except LakeXpressError as e:
            return respond(f"Error: {str(e)}", {
                "status": "error",
                "tool": "lakexpress_preview_command",
                "error": str(e),
            })

    async def handle_execute_command(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle lakexpress_execute_command tool."""
        if command_builder is None:
            return respond(
                "Error: LakeXpress server failed to initialize. Please check LAKEXPRESS_PATH.",
                {"status": "error", "tool": "lakexpress_execute_command",
                 "error": "LakeXpress server failed to initialize."},
            )

        if command_builder.preview_only:
            return respond(
                (
                    "Execution requires the LakeXpress binary. "
                    "Download from https://arpe.io and set LAKEXPRESS_PATH to enable."
                ),
                {"status": "error", "tool": "lakexpress_execute_command",
                 "error": "Binary not configured (command-builder mode).", "preview_only": True},
            )

        # Check confirmation
        if not arguments.get("confirmation", False):
            return respond(
                (
                    "# Execution Blocked\n\n"
                    "You must set `confirmation: true` to execute a command.\n"
                    "This safety mechanism ensures commands are only executed with explicit approval.\n\n"
                    "Please review the command carefully and confirm by setting:\n"
                    "```json\n"
                    '{"confirmation": true}\n'
                    "```"
                ),
                {"status": "error", "tool": "lakexpress_execute_command",
                 "error": "confirmation=true is required to execute."},
            )

        # Get command
        raw_command = arguments.get("command", "")
        if not raw_command:
            return respond(
                "Error: No command provided. Please provide the command from lakexpress_preview_command.",
                {"status": "error", "tool": "lakexpress_execute_command",
                 "error": "No command provided."},
            )

        # The command comes as the argv list or as the quoted command_string
        try:
            command = parse_command(raw_command)
        except ValueError as e:
            return respond(
                f"Error parsing command: {str(e)}",
                {"status": "error", "tool": "lakexpress_execute_command",
                 "error": f"Could not parse command: {str(e)}"},
            )

        # Execute
        try:
            logger.info("Starting LakeXpress execution...")
            return_code, stdout, stderr = command_builder.execute_command(
                command, timeout=timeout, log_dir=log_dir
            )

            # Format response
            success = return_code == 0
            log_dir_str = str(log_dir) if log_dir else "(not configured)"

            response = [
                f"# LakeXpress {'Completed' if success else 'Failed'}",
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
                            "- Check the authentication file and credentials",
                            "- Verify database connectivity",
                            "- Review the full log file for more information",
                        ]
                    )

            return respond("\n".join(response), {
                "status": "ok",
                "tool": "lakexpress_execute_command",
                "success": success,
                "return_code": return_code,
                "stdout": stdout or "",
                "stderr": stderr or "",
                "diagnostics": diagnostics,
                "log_dir": log_dir_str,
            })

        except LakeXpressError as e:
            return respond(f"# Execution Failed\n\nError: {str(e)}", {
                "status": "error",
                "tool": "lakexpress_execute_command",
                "error": str(e),
            })

    async def handle_list_capabilities(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle lakexpress_list_capabilities tool."""
        caps = get_supported_capabilities()

        response = [
            "# LakeXpress Capabilities",
            "",
        ]

        # Source databases
        response.append("## Source Databases")
        response.append("")
        for db in caps["Source Databases"]:
            response.append(f"- {db}")
        response.append("")

        # Source extraction path (ADBC or native)
        response.append("## Source Extraction (0.6.3+)")
        response.append("")
        for line in caps["Source Extraction (0.6.3+)"]:
            response.append(f"- {line}")
        response.append("")

        # Log databases
        response.append("## Log Databases")
        response.append("")
        for db in caps["Log Databases"]:
            response.append(f"- {db}")
        response.append("")

        # Storage backends
        response.append("## Storage Backends")
        response.append("")
        for backend in caps["Storage Backends"]:
            response.append(f"- {backend}")
        response.append("")

        # Publishing targets
        response.append("## Publishing Targets")
        response.append("")
        for target in caps["Publishing Targets"]:
            response.append(f"- {target}")
        response.append("")

        # Compression types
        response.append("## Compression Types")
        response.append("")
        for comp in caps["Compression Types"]:
            response.append(f"- `{comp}`")
        response.append("")

        # Commands
        response.append("## Available Commands")
        response.append("")
        for cmd_name, cmd_desc in caps["Commands"].items():
            response.append(f"- **{cmd_name}**: {cmd_desc}")
        response.append("")

        return [TextContent(type="text", text="\n".join(response))]

    async def handle_suggest_workflow(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle lakexpress_suggest_workflow tool."""
        source_type = arguments.get("source_type", "")
        destination = arguments.get("destination", "")
        publish_target = arguments.get("publish_target")

        workflow = suggest_workflow(source_type, destination, publish_target)

        response = [
            "# LakeXpress Workflow Suggestion",
            "",
            f"**Source**: {workflow['source_type']}",
            f"**Destination**: {workflow['destination']}",
        ]
        if workflow["publish_target"]:
            response.append(f"**Publish Target**: {workflow['publish_target']}")
        response.append("")

        response.append("## Steps:")
        response.append("")
        for step in workflow["steps"]:
            response.append(f"### Step {step['step']}: {step['command']}")
            response.append(f"{step['description']}")
            response.append("")
            response.append("```bash")
            response.append(step["example"])
            response.append("```")
            response.append("")

        response.append("## Notes:")
        response.append("")
        for note in workflow["notes"]:
            response.append(f"- {note}")
        response.append("")

        # Source type and publish target known here, not in a preview:
        # warn when the detected binary is too old for them
        if command_builder is not None:
            detector = command_builder.version_detector
            version_warnings = check_version_compatibility(
                "workflow",
                {
                    "source_db_type": source_type,
                    "publish_target": publish_target or "",
                },
                detector.capabilities,
                detector._detected_version,
            )
            if version_warnings:
                response.append("## Version Compatibility Warnings")
                response.append("")
                for warning in version_warnings:
                    response.append(f"- {warning}")
                response.append("")

        return [TextContent(type="text", text="\n".join(response))]

    async def handle_get_version(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle lakexpress_get_version tool."""
        if command_builder is None:
            return [
                TextContent(
                    type="text",
                    text=(
                        "Error: LakeXpress server failed to initialize.\n"
                        f"Expected binary location: {binary_path}\n"
                        "Please set LAKEXPRESS_PATH environment variable correctly."
                    ),
                )
            ]

        version_info = command_builder.get_version()
        caps = version_info["capabilities"]

        response = [
            "# LakeXpress Version Information",
            "",
        ]

        if version_info.get("preview_only"):
            response += [
                "**Mode**: Command builder (execution not available)",
                f"**Binary Path**: {version_info['binary_path']}",
                f"**Message**: {version_info.get('message', '')}",
                "",
                "Capabilities below are based on the latest known version.",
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
            "## Supported Source Databases:",
            ", ".join(f"`{d}`" for d in caps["source_databases"]),
            "",
            "## Supported Log Databases:",
            ", ".join(f"`{d}`" for d in caps["log_databases"]),
            "",
            "## Supported Storage Backends:",
            ", ".join(f"`{b}`" for b in caps["storage_backends"]),
            "",
            "## Supported Publishing Targets:",
            ", ".join(f"`{t}`" for t in caps["publish_targets"]),
            "",
            "## Compression Types:",
            ", ".join(f"`{c}`" for c in caps["compression_types"]),
            "",
            "## Feature Flags:",
            f"- No Banner: {'Yes' if caps['supports_no_banner'] else 'No'}",
            f"- Version Flag: {'Yes' if caps['supports_version_flag'] else 'No'}",
            f"- Incremental: {'Yes' if caps['supports_incremental'] else 'No'}",
            f"- Cleanup: {'Yes' if caps['supports_cleanup'] else 'No'}",
            f"- Quiet FastBCP: {'Yes' if caps['supports_quiet_fbcp'] else 'No'}",
            f"- No Progress: {'Yes' if caps['supports_no_progress'] else 'No'}",
            f"- Resume: {'Yes' if caps['supports_resume'] else 'No'}",
            f"- License: {'Yes' if caps['supports_license'] else 'No'}",
            f"- Env Name: {'Yes' if caps['supports_env_name'] else 'No'}",
            f"- License Required: {'Yes' if caps['requires_license'] else 'No'}",
            f"- Unbounded Number Type: {'Yes' if caps['supports_unbounded_number_type'] else 'No'}",
            f"- Parallel Degree 0 / Negative: {'Yes' if caps['supports_auto_parallel_degree'] else 'No'}",
            f"- Sends --method Physical: {'Yes' if caps['sends_physical_method'] else 'No'}",
            f"- FastBCP Debug Log with --log_level DEBUG: {'Yes' if caps['supports_fastbcp_debug_log'] else 'No'}",
            f"- DataDriven / Timepartition Exports Broken (0.6.11-0.6.14): {'Yes' if caps['partitioned_export_broken'] else 'No'}",
            f"- Physical in fastbcp_table_config: {'Yes' if caps['supports_physical_in_table_config'] else 'No'}",
            f"- Publish Jobs (--publish_n_jobs): {'Yes' if caps['supports_publish_n_jobs'] else 'No'}",
            f"- Parquet Row Group Size (--parquet_row_group_size): {'Yes' if caps['supports_parquet_row_group_size'] else 'No'}",
            f"- Resume --force: {'Yes' if caps['supports_resume_force'] else 'No'}",
            f"- Per-table Publish of sync (Snowflake): {'Yes' if caps['publishes_per_table'] else 'No'}",
            f"- Every Increment Kept on Redshift / Databricks / Fabric Warehouse: {'Yes' if caps['keeps_every_increment'] else 'No'}",
            f"- Oracle ORA_ROWSCN Bound from the Current SCN: {'Yes' if caps['supports_oracle_scn_bound'] else 'No'}",
            f"- Partition-level Sync (--incremental_partition_config): {'Yes' if caps['supports_partition_sync'] else 'No'}",
        ]

        return [TextContent(type="text", text="\n".join(response))]

    # --- Dispatch function ---

    async def handle_info(arguments: Dict[str, Any]) -> list[TextContent]:
        """Handle lakexpress_info tool — dispatch based on action parameter."""
        action = arguments.get("action", "")
        if action == "capabilities":
            return await handle_list_capabilities(arguments)
        elif action == "workflow":
            return await handle_suggest_workflow(arguments)
        elif action == "version":
            return await handle_get_version(arguments)
        else:
            return [TextContent(
                type="text",
                text=f"Unknown action '{action}'. Valid actions: capabilities, workflow, version.",
            )]

    async def handle_call(name: str, arguments: Any) -> Optional[list[TextContent]]:
        """Route tool calls to the appropriate handler."""
        if name == "lakexpress_preview_command":
            return await handle_preview_command(arguments)
        elif name == "lakexpress_execute_command":
            return await handle_execute_command(arguments)
        elif name == "lakexpress_info":
            return await handle_info(arguments)
        return None

    return tools, handle_call


def _build_command_explanation(request: LakeXpressRequest) -> str:
    """Build a human-readable explanation of what the command will do."""
    cmd = request.command
    parts = []

    if cmd in (CommandType.LOGDB_INIT, CommandType.LXDB_INIT):
        parts.append("Initialize the log database schema")
        parts.append("This creates the required tables for LakeXpress sync management")

    elif cmd in (CommandType.LOGDB_DROP, CommandType.LXDB_DROP):
        parts.append("Drop the log database schema")
        parts.append(
            "WARNING: This will permanently delete all sync history and configuration"
        )
        drop_params = request.logdb_drop or request.lxdb_drop
        if drop_params and drop_params.confirm:
            parts.append("Confirmation flag is set -- operation will proceed")

    elif cmd in (CommandType.LOGDB_TRUNCATE, CommandType.LXDB_TRUNCATE):
        parts.append("Clear all data from the log database while keeping the schema")
        truncate_params = request.logdb_truncate or request.lxdb_truncate
        if truncate_params and truncate_params.sync_id:
            parts.append(
                f"Only data for sync_id '{truncate_params.sync_id}' will be cleared"
            )

    elif cmd in (CommandType.LOGDB_LOCKS, CommandType.LXDB_LOCKS):
        parts.append("Show currently locked tables in the log database")
        locks_params = request.logdb_locks or request.lxdb_locks
        if locks_params and locks_params.sync_id:
            parts.append(f"Filtering by sync_id: {locks_params.sync_id}")

    elif cmd in (CommandType.LOGDB_RELEASE_LOCKS, CommandType.LXDB_RELEASE_LOCKS):
        parts.append("Release stale or stuck table locks")
        release_params = request.logdb_release_locks or request.lxdb_release_locks
        if release_params:
            if release_params.max_age_hours is not None:
                parts.append(
                    f"Only locks older than {release_params.max_age_hours} hours"
                )
            if release_params.table_id:
                parts.append(f"For table_id: {release_params.table_id}")

    elif cmd == CommandType.CONFIG_CREATE:
        p = request.config_create
        if p:
            parts.append("Create a new sync configuration")
            parts.append(f"Source database: {p.source_db_auth_id}")
            if p.source_schema_name:
                parts.append(f"Source schema(s): {p.source_schema_name}")
            if p.output_dir:
                parts.append(f"Output to local directory: {p.output_dir}")
            elif p.target_storage_id:
                parts.append(f"Output to cloud storage: {p.target_storage_id}")
            if p.publish_target:
                parts.append(f"Publish to: {p.publish_target}")
            if p.n_jobs and p.n_jobs > 1:
                parts.append(f"Concurrent table exports: {p.n_jobs}")
            for spec in p.incremental_partition_config or []:
                parts.append(
                    f"One watermark per tag: {spec} (LakeXpress 0.7.1+, SQL Server "
                    "source, publish to Snowflake only)"
                )
            if p.publish_n_jobs is not None:
                parts.append(
                    f"Tables published at the same time: {p.publish_n_jobs} (used by "
                    "sync on Snowflake only, LakeXpress 0.7.0+)"
                )
            if p.parquet_row_group_size is not None:
                parts.append(
                    f"Parquet row groups of {p.parquet_row_group_size} rows "
                    "(LakeXpress 0.7.0+)"
                )
            if p.fastbcp_p is not None:
                if p.fastbcp_p == 0:
                    degree = "every core of the machine (LakeXpress 0.6.16+)"
                elif p.fastbcp_p < 0:
                    degree = (
                        f"the cores of the machine divided by {-p.fastbcp_p} "
                        "(LakeXpress 0.6.16+)"
                    )
                else:
                    degree = str(p.fastbcp_p)
                parts.append(
                    f"FastBCP parallel degree of the large tables: {degree}"
                )
                if p.fastbcp_p < 1 and p.n_jobs and p.n_jobs > 1:
                    parts.append(
                        "With n_jobs above 1 and a degree of 0 or below, the "
                        "exports together can ask for more streams than there "
                        "are cores"
                    )
            if p.compression_type:
                parts.append(f"Compression: {p.compression_type.value}")
                if p.compression_type.value == "Lz4":
                    parts.append(
                        "Lz4 is the deprecated LZ4 framing, which DuckDB "
                        "(MotherDuck, DuckLake) refuses to read: prefer Lz4Raw "
                        "(LakeXpress 0.6.16+)"
                    )
            if p.incremental_table:
                parts.append(
                    f"Incremental tables configured: {len(p.incremental_table)}"
                )
            if p.unbounded_number_type:
                parts.append(
                    "Oracle NUMBER without precision published to Snowflake as: "
                    + {
                        "decimal": "NUMBER(38,18), rounded beyond the 18th decimal place",
                        "varchar": "VARCHAR, every digit kept",
                        "decimal_strict": "NUMBER(38,18), the export fails on a value that does not fit",
                    }[p.unbounded_number_type.value]
                )

    elif cmd == CommandType.CONFIG_DELETE:
        if request.config_delete:
            parts.append(f"Delete sync configuration: {request.config_delete.sync_id}")

    elif cmd == CommandType.CONFIG_LIST:
        parts.append("List all sync configurations")
        if request.config_list and request.config_list.env_name:
            parts.append(f"Filtered by environment: {request.config_list.env_name}")

    elif cmd == CommandType.SYNC:
        parts.append("Execute full sync (export + publish)")
        if request.sync:
            if request.sync.sync_id:
                parts.append(f"Sync ID: {request.sync.sync_id}")
            if request.sync.resume:
                parts.append("Resuming an incomplete run")
            if request.sync.force:
                parts.append(
                    "Take over the run even if it is still marked running (LakeXpress "
                    "0.7.0+): check first that no other process is running it"
                )

    elif cmd == CommandType.SYNC_EXPORT:
        parts.append("Execute export phase only")
        if request.sync_export and request.sync_export.sync_id:
            parts.append(f"Sync ID: {request.sync_export.sync_id}")

    elif cmd == CommandType.SYNC_PUBLISH:
        parts.append("Execute publish phase only")
        if request.sync_publish and request.sync_publish.sync_id:
            parts.append(f"Sync ID: {request.sync_publish.sync_id}")
        if request.sync_publish and request.sync_publish.run_id:
            parts.append(f"Run ID: {request.sync_publish.run_id}")

    elif cmd == CommandType.SYNC_RESET_PARTITION:
        reset = request.sync_reset_partition
        if reset:
            tags = "every tag" if reset.all_partitions else reset.partition_values
            parts.append(f"Mark for reload in {reset.table}: {tags}")
            parts.append("The next sync reloads them; this command exports nothing")

    elif cmd == CommandType.RUN:
        if request.run:
            parts.append(f"Run export from YAML config: {request.run.config}")

    elif cmd == CommandType.STATUS:
        parts.append("Query sync/run status")
        if request.status:
            if request.status.sync_id:
                parts.append(f"Sync ID: {request.status.sync_id}")
            if request.status.run_id:
                parts.append(f"Run ID: {request.status.run_id}")
            if request.status.verbose:
                parts.append("Verbose output enabled")

    elif cmd == CommandType.CLEANUP:
        if request.cleanup:
            parts.append(
                f"Clean up orphaned runs for sync_id: {request.cleanup.sync_id}"
            )
            if request.cleanup.older_than:
                parts.append(f"Only runs older than: {request.cleanup.older_than}")
            if request.cleanup.status:
                parts.append(f"Only runs with status: {request.cleanup.status.value}")
            if request.cleanup.dry_run:
                parts.append("DRY RUN -- no actual deletions")

    # Commands that run FastBCP: --log_level DEBUG reaches it from 0.6.16
    exporting = {
        CommandType.SYNC: request.sync,
        CommandType.SYNC_EXPORT: request.sync_export,
        CommandType.RUN: request.run,
    }.get(cmd)
    if (
        exporting is not None
        and exporting.log_level is not None
        and exporting.log_level.value == "DEBUG"
    ):
        parts.append(
            "Log level DEBUG: from LakeXpress 0.6.16, FastBCP also logs at "
            "Debug level and prints the queries it sends to the source"
        )

    return "\n".join(f"{i+1}. {part}" for i, part in enumerate(parts))
