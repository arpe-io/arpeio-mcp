"""
FastBCP command builder extending the base Arpe.io command builder.

This module provides functionality to build, validate, and execute
FastBCP commands with proper security measures.
"""

import logging
from typing import Any, Dict, List, Optional

from src.base.command_builder import BaseCommandBuilder, ArpeToolError
from src.base.secret_references import is_secret_reference
from src.base.version_detector import BaseVersionDetector

from .validators import (
    ExportRequest,
    SourceConnectionConfig,
    OutputConfig,
    BACKUP_TYPES,
    native_source_type,
)
from .version import VERSION_REGISTRY


logger = logging.getLogger(__name__)


class FastBCPError(ArpeToolError):
    """Exception for FastBCP operations (backwards compatibility)."""

    pass


class CommandBuilder(BaseCommandBuilder):
    """Builds FastBCP commands from validated requests."""

    PRODUCT_NAME = "FastBCP"
    DOWNLOAD_URL = "https://arpe.io"
    DEFAULT_TIMEOUT = 1800
    SENSITIVE_FLAGS = {
        "--sourcepassword",
        "-x",
        "-X",  # the short name of --sourcepassword
        "--sourceconnectstring",
        "-g",
    }

    # Password options whose value can be a secret reference (FastBCP 1.8.1+)
    PASSWORD_FLAGS = {"--sourcepassword", "-x", "-X"}

    def mask_password(self, command: List[str]) -> List[str]:
        """Mask the password and the connection string, except a password given as a
        secret reference ({secret:...}): it names the secret, not its value.
        Connection strings stay masked whole, as they can hold a plain password
        next to a reference."""
        masked = super().mask_password(command)
        for i in range(1, len(command)):
            if command[i - 1] in self.PASSWORD_FLAGS and is_secret_reference(command[i]):
                masked[i] = command[i]
        return masked

    def _create_version_detector(self) -> BaseVersionDetector:
        """Create a FastBCP version detector."""
        return BaseVersionDetector(
            str(self.binary_path),
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )

    def _get_version_capabilities(self, caps) -> dict:
        """Format capabilities dict for version info response."""
        return {
            "source_types": sorted(caps.source_types),
            "output_formats": sorted(caps.output_formats),
            "parallelism_methods": sorted(caps.parallelism_methods),
            "storage_targets": sorted(caps.storage_targets),
            "supports_nobanner": caps.supports_nobanner,
            "supports_version_flag": caps.supports_version_flag,
            "supports_cloud_profile": caps.supports_cloud_profile,
            "supports_merge": caps.supports_merge,
            "supports_config_file": caps.supports_config_file,
            "supports_backup_encryption": caps.supports_backup_encryption,
            "supports_backup_rman_paths": caps.supports_backup_rman_paths,
            "supports_backup_mssql_changes": caps.supports_backup_mssql_changes,
            "supports_backup_mssql_restore_log": caps.supports_backup_mssql_restore_log,
            "supports_backup_mssql_log_backups": caps.supports_backup_mssql_log_backups,
            "supports_backup_mssql_point_in_time": caps.supports_backup_mssql_point_in_time,
            "supports_secret_references": caps.supports_secret_references,
            "supports_tls_profiles": caps.supports_tls_profiles,
            "refuses_merge_parquet_json_xlsx": caps.refuses_merge_parquet_json_xlsx,
            "parallel_keys_keep_null_rows": caps.parallel_keys_keep_null_rows,
            "supports_random_hana_ntile_mysql": caps.supports_random_hana_ntile_mysql,
            "supports_odbc_informix": caps.supports_odbc_informix,
            "supports_backup_mssql_log_events_filter": caps.supports_backup_mssql_log_events_filter,
        }

    def build_command(
        self, request: ExportRequest, config_file: Optional[str] = None
    ) -> List[str]:
        """
        Build a FastBCP command from a validated request.

        Args:
            request: Validated export request
            config_file: Optional path to a YAML config file

        Returns:
            Command as list of strings (suitable for subprocess)
        """
        cmd = [str(self.binary_path)]

        # Add source connection parameters
        cmd.extend(self._build_source_params(request.source))

        # Add output parameters
        cmd.extend(self._build_output_params(request.output))

        # Add export options
        cmd.extend(self._build_option_params(request.options))

        # Add config file if provided
        if config_file:
            cmd.extend(["--config", config_file])

        return cmd

    def _build_source_params(self, source: SourceConnectionConfig) -> List[str]:
        """Build source connection parameters."""
        params = []

        # Connection type
        params.extend(["--sourceconnectiontype", source.type])

        # Connection string or individual parameters
        if source.type in BACKUP_TYPES:
            # Backup files: --server is the backup directory, --sourceuser /
            # --sourcepassword the private key of an encrypted backup_mssql
            # backup, and a connection string only carries driver options.
            if source.server:
                params.extend(["--sourceserver", source.server])
            if source.user:
                params.extend(["--sourceuser", source.user])
            if source.password:
                params.extend(["--sourcepassword", source.password])
            if source.connect_string:
                params.extend(["--sourceconnectstring", source.connect_string])
        elif source.connect_string:
            params.extend(["--sourceconnectstring", source.connect_string])
        elif source.dsn:
            params.extend(["--sourcedsn", source.dsn])
        else:
            # Standard connection parameters
            if source.server:
                params.extend(["--sourceserver", source.server])
            if source.user:
                params.extend(["--sourceuser", source.user])
            if source.password:
                params.extend(["--sourcepassword", source.password])
            if source.trusted_auth:
                params.append("--sourcetrusted")

        # Database, schema, table/query
        if source.database:
            params.extend(["--sourcedatabase", source.database])
        if source.schema:
            params.extend(["--sourceschema", source.schema])
        if source.table:
            params.extend(["--sourcetable", source.table])
        elif source.query:
            params.extend(["--query", source.query])

        # Provider (for OleDB)
        if source.provider:
            params.extend(["--sourceprovider", source.provider])

        # Application intent
        if source.application_intent:
            params.extend(["--applicationintent", source.application_intent.value])

        return params

    def _build_output_params(self, output: OutputConfig) -> List[str]:
        """Build output file parameters."""
        params = []

        # File output drives the format: FastBCP infers the output format from
        # the --fileoutput extension and has no --format flag. Synthesize a
        # filename when only a directory is given so the chosen format is still
        # expressed via its extension.
        file_output = output.file_output or f"output.{output.format.value}"
        params.extend(["--fileoutput", file_output])
        if output.directory:
            params.extend(["--directory", output.directory])

        # Cloud output is selected by a cloud --directory path together with
        # --cloudprofile (emitted from the options); FastBCP has no
        # --storagetarget flag.

        # Delimiter
        if output.delimiter:
            params.extend(["--delimiter", output.delimiter])

        # Quotes
        if output.quotes:
            params.extend(["--quotes", output.quotes])

        # Encoding
        if output.encoding:
            params.extend(["--encoding", output.encoding])

        # No header
        if output.no_header:
            params.append("--noheader")

        # Decimal separator
        if output.decimal_separator:
            params.extend(["--decimalseparator", output.decimal_separator.value])

        # Date format
        if output.date_format:
            params.extend(["--dateformat", output.date_format])

        # Bool format
        if output.bool_format:
            params.extend(["--boolformat", output.bool_format.value])

        # Parquet compression
        if output.parquet_compression:
            params.extend(["--parquetcompression", output.parquet_compression.value])

        # Timestamped
        if output.timestamped:
            params.append("--timestamped")

        # Merge: an option with a value (true / false), not a switch. Without one
        # FastBCP stops: "Value argument M(merge) must be followed by a value".
        if output.merge:
            params.extend(["--merge", "true"])

        return params

    def _build_option_params(self, options) -> List[str]:
        """Build export option parameters."""
        params = []

        # Parallelism method
        params.extend(["--parallelmethod", options.method.value])

        # Distribute key column
        if options.distribute_key_column:
            if options.method.value == "Timepartition":
                # Timepartition uses a special tuple format: (datecolumn, year, month)
                col = options.distribute_key_column
                params.extend(
                    ["--distributekeycolumn", f"({col}, year, month)"]
                )
            else:
                params.extend(
                    ["--distributekeycolumn", options.distribute_key_column]
                )

        # Degree of parallelism
        params.extend(["--paralleldegree", str(options.degree)])

        # Note: FastBCP (unlike FastTransfer) has no --loadmode, --batchsize or
        # --mapmethod flags. They are intentionally not emitted here.

        # Run ID
        if options.run_id:
            params.extend(["--runid", options.run_id])

        # Data driven query
        if options.data_driven_query:
            params.extend(["--datadrivenquery", options.data_driven_query])

        # Settings file
        if options.settings_file:
            params.extend(["--settingsfile", options.settings_file])

        # Log level
        if options.log_level:
            params.extend(["--loglevel", options.log_level.value])

        # No banner
        if options.no_banner:
            params.append("--nobanner")

        # License path
        if options.license_path:
            params.extend(["--license", options.license_path])

        # Cloud profile
        if options.cloud_profile:
            params.extend(["--cloudprofile", options.cloud_profile])

        return params


def get_supported_formats() -> Dict[str, Any]:
    """
    Get supported database sources, output formats, and storage targets.

    Returns:
        Dictionary with database sources, output formats, and storage targets
    """
    return {
        "Database Sources": {
            "PostgreSQL (pgsql, pgcopy)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "SQL Server (mssql, msoledbsql, odbc, oledb)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "Oracle (oraodp)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "MySQL (mysql)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "Netezza (nzcopy, nzoledb, nzsql)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "ClickHouse (clickhouse)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "SAP HANA (hana)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "Teradata (teradata)": [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ],
            "ADBC (adbc_mssql 1.0+, adbc_pgsql 1.1+, adbc_oracle 1.2+, adbc_netezza 1.3+, adbc_teradata 1.4+, adbc_db2 1.7+, adbc_informix 1.9+)": [
                "parquet",
            ],
            "SQL Server backup files .bak / .trn (backup_mssql 1.5+: full, differential, encrypted / TDE; log backups 1.7.5+)": [
                "parquet",
            ],
            "Oracle RMAN backup sets (backup_rman 1.6+: full, incremental from 1.6.8)": [
                "parquet",
            ],
        },
        "Output Formats": ["csv", "tsv", "json", "bson", "parquet", "xlsx", "binary"],
        "Storage Targets": [
            "local",
            "s3",
            "s3compatible",
            "azure_blob",
            "azure_datalake",
            "fabric_onelake",
            "gcs",
        ],
    }


def suggest_parallelism_method(
    source_type: str,
    has_numeric_key: bool,
    has_identity_column: bool,
    table_size_estimate: str,
    physical_supported: bool = True,
) -> Dict[str, str]:
    """
    Suggest optimal parallelism method based on source database and table characteristics.

    Args:
        source_type: Source database type
        has_numeric_key: Whether table has a numeric key column
        has_identity_column: Whether table has an identity/auto-increment column
        table_size_estimate: Table size ('small', 'medium', 'large')
        physical_supported: Whether the FastBCP binary accepts the Physical
            method (1.4+). When False, the deprecated engine-specific name
            (Ctid, Rowid, Physloc, NZDataSlice) is returned instead.

    Returns:
        Dictionary with 'method' and 'explanation' keys
    """
    # ADBC types share the parallel planning of their native counterpart
    source_lower = native_source_type(source_type)

    # Small tables - no parallelism needed
    if table_size_estimate == "small":
        return {
            "method": "None",
            "explanation": "Table is small - parallelism overhead would likely reduce performance. Use None for best results.",
        }

    # Backup files: None or Physical (resolved to Pages), nothing else
    if source_lower in ("backup_mssql", "backup_rman"):
        return {
            "method": "Physical",
            "explanation": (
                "Backup source detected: only None and Physical are available. Physical "
                "resolves to Pages, each thread reading its own slice of the table's "
                "pages (or rowgroups, or blocks); with schema and table or with a query, no key column."
            ),
        }

    def physical(engine_method: str, explanation: str) -> Dict[str, str]:
        if physical_supported:
            return {
                "method": "Physical",
                "explanation": (
                    f"{explanation} Physical (FastBCP 1.4+) resolves to {engine_method} "
                    f"for this connection type; it needs schema and table, no key column."
                ),
            }
        return {
            "method": engine_method,
            "explanation": (
                f"{explanation} This FastBCP version predates Physical, so use "
                f"{engine_method} directly."
            ),
        }

    # PostgreSQL - physical tuple id (Ctid)
    if source_lower in ["pgsql", "pgcopy", "postgresql"]:
        return physical(
            "Ctid",
            "PostgreSQL source detected. Splitting on the native tuple identifier (CTID) reads the table in parallel without a key column.",
        )

    # Oracle - ROWID
    if source_lower in ["oraodp"]:
        return physical(
            "Rowid",
            "Oracle source detected. Splitting on the native ROWID reads the table in parallel without a key column.",
        )

    # Netezza - data slices
    if source_lower in ["nzcopy", "nzoledb", "nzsql", "netezza"]:
        return physical(
            "NZDataSlice",
            "Netezza source detected. Splitting on the Netezza data slices gives one chunk per slice, through a shared work queue.",
        )

    # SQL Server without numeric key - physical row location (Physloc)
    if source_lower in ["mssql", "msoledbsql"] and not has_numeric_key:
        return physical(
            "Physloc",
            "SQL Server source detected without numeric key. Splitting on the physical row location needs no key column.",
        )

    # If has numeric key - RangeId or Random are good choices
    if has_numeric_key:
        if has_identity_column or table_size_estimate == "large":
            return {
                "method": "RangeId",
                "explanation": "RangeId recommended for tables with numeric keys. It distributes data by dividing the numeric range into chunks, providing good load balancing for large tables.",
            }
        else:
            return {
                "method": "Ntile",
                "explanation": "Ntile recommended for a numeric key: it builds chunks with equal row counts even when key values have gaps. An index on the key keeps it cheap.",
            }

    # No specific optimization available - use DataDriven or Ntile
    if table_size_estimate == "large":
        return {
            "method": "DataDriven",
            "explanation": "DataDriven method recommended. Distributes based on distinct values of a key column. Choose a column with good cardinality for best results.",
        }
    else:
        return {
            "method": "Ntile",
            "explanation": "Ntile method recommended. Evenly distributes data across parallel workers. Works with numeric, date, or string columns.",
        }
