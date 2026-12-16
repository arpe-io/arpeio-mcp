"""
LakeXpress command builder extending the base Arpe.io command builder.

This module provides the LakeXpress-specific command building logic,
delegating binary validation, execution, password masking, and version
detection to the base classes.
"""

import logging
from typing import Any, Dict, List, Optional

from ..base.command_builder import BaseCommandBuilder, ArpeToolError
from ..base.version_detector import BaseVersionDetector
from .validators import (
    LakeXpressRequest,
    CommandType,
    LogdbInitParams,
    LogdbDropParams,
    LogdbTruncateParams,
    LogdbLocksParams,
    LogdbReleaseLocksParams,
    ConfigCreateParams,
    ConfigDeleteParams,
    ConfigListParams,
    SyncParams,
    SyncExportParams,
    SyncPublishParams,
    SyncResetPartitionParams,
    RunParams,
    StatusParams,
    CleanupParams,
)
from .version import VERSION_REGISTRY, VersionCapabilities


logger = logging.getLogger(__name__)


class LakeXpressError(ArpeToolError):
    """LakeXpress-specific exception for backwards compatibility."""
    pass


class CommandBuilder(BaseCommandBuilder):
    """Builds LakeXpress commands from validated requests."""

    PRODUCT_NAME = "LakeXpress"
    DOWNLOAD_URL = "https://arpe.io"
    DEFAULT_TIMEOUT = 3600
    SENSITIVE_FLAGS = set()

    def _create_version_detector(self) -> BaseVersionDetector:
        """Create a LakeXpress version detector."""
        return BaseVersionDetector(
            str(self.binary_path),
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )

    def build_command(self, request: LakeXpressRequest) -> List[str]:
        """
        Build a LakeXpress command from a validated request.

        Args:
            request: Validated LakeXpress request

        Returns:
            Command as list of strings (suitable for subprocess)
        """
        cmd = request.command

        if cmd == CommandType.LOGDB_INIT:
            assert request.logdb_init is not None
            return self._build_logdb_init(request.logdb_init)
        elif cmd == CommandType.LOGDB_DROP:
            assert request.logdb_drop is not None
            return self._build_logdb_drop(request.logdb_drop)
        elif cmd == CommandType.LOGDB_TRUNCATE:
            assert request.logdb_truncate is not None
            return self._build_logdb_truncate(request.logdb_truncate)
        elif cmd == CommandType.LOGDB_LOCKS:
            assert request.logdb_locks is not None
            return self._build_logdb_locks(request.logdb_locks)
        elif cmd == CommandType.LOGDB_RELEASE_LOCKS:
            assert request.logdb_release_locks is not None
            return self._build_logdb_release_locks(request.logdb_release_locks)
        elif cmd == CommandType.LXDB_INIT:
            assert request.lxdb_init is not None
            return self._build_lxdb_init(request.lxdb_init)
        elif cmd == CommandType.LXDB_DROP:
            assert request.lxdb_drop is not None
            return self._build_lxdb_drop(request.lxdb_drop)
        elif cmd == CommandType.LXDB_TRUNCATE:
            assert request.lxdb_truncate is not None
            return self._build_lxdb_truncate(request.lxdb_truncate)
        elif cmd == CommandType.LXDB_LOCKS:
            assert request.lxdb_locks is not None
            return self._build_lxdb_locks(request.lxdb_locks)
        elif cmd == CommandType.LXDB_RELEASE_LOCKS:
            assert request.lxdb_release_locks is not None
            return self._build_lxdb_release_locks(request.lxdb_release_locks)
        elif cmd == CommandType.CONFIG_CREATE:
            assert request.config_create is not None
            return self._build_config_create(request.config_create)
        elif cmd == CommandType.CONFIG_DELETE:
            assert request.config_delete is not None
            return self._build_config_delete(request.config_delete)
        elif cmd == CommandType.CONFIG_LIST:
            assert request.config_list is not None
            return self._build_config_list(request.config_list)
        elif cmd == CommandType.SYNC:
            assert request.sync is not None
            return self._build_sync(request.sync)
        elif cmd == CommandType.SYNC_EXPORT:
            assert request.sync_export is not None
            return self._build_sync_export(request.sync_export)
        elif cmd == CommandType.SYNC_PUBLISH:
            assert request.sync_publish is not None
            return self._build_sync_publish(request.sync_publish)
        elif cmd == CommandType.SYNC_RESET_PARTITION:
            assert request.sync_reset_partition is not None
            return self._build_sync_reset_partition(request.sync_reset_partition)
        elif cmd == CommandType.RUN:
            assert request.run is not None
            return self._build_run(request.run)
        elif cmd == CommandType.STATUS:
            assert request.status is not None
            return self._build_status(request.status)
        elif cmd == CommandType.CLEANUP:
            assert request.cleanup is not None
            return self._build_cleanup(request.cleanup)
        else:
            raise LakeXpressError(f"Unknown command type: {cmd}")

    def _get_version_capabilities(self, caps) -> dict:
        """Format version capabilities as a dictionary."""
        if caps is None:
            return {}
        return {
            "source_databases": sorted(caps.source_databases),
            "log_databases": sorted(caps.log_databases),
            "storage_backends": sorted(caps.storage_backends),
            "publish_targets": sorted(caps.publish_targets),
            "compression_types": sorted(caps.compression_types),
            "commands": sorted(caps.commands),
            "supports_no_banner": caps.supports_no_banner,
            "supports_version_flag": caps.supports_version_flag,
            "supports_incremental": caps.supports_incremental,
            "supports_cleanup": caps.supports_cleanup,
            "supports_quiet_fbcp": caps.supports_quiet_fbcp,
            "supports_no_progress": caps.supports_no_progress,
            "supports_resume": caps.supports_resume,
            "supports_license": caps.supports_license,
            "supports_env_name": caps.supports_env_name,
            "requires_license": caps.requires_license,
            "supports_unbounded_number_type": caps.supports_unbounded_number_type,
            "supports_auto_parallel_degree": caps.supports_auto_parallel_degree,
            "sends_physical_method": caps.sends_physical_method,
            "supports_fastbcp_debug_log": caps.supports_fastbcp_debug_log,
            "partitioned_export_broken": caps.partitioned_export_broken,
            "supports_physical_in_table_config": caps.supports_physical_in_table_config,
            "supports_publish_n_jobs": caps.supports_publish_n_jobs,
            "supports_parquet_row_group_size": caps.supports_parquet_row_group_size,
            "supports_resume_force": caps.supports_resume_force,
            "publishes_per_table": caps.publishes_per_table,
            "keeps_every_increment": caps.keeps_every_increment,
            "supports_oracle_scn_bound": caps.supports_oracle_scn_bound,
            "supports_partition_sync": caps.supports_partition_sync,
        }

    def _build_global_options(self, params) -> List[str]:
        """Build global option flags shared across most commands."""
        args = []
        args.extend(["-a", params.auth_file])
        args.extend(["--lxdb_auth_id", params.log_db_auth_id])
        if params.log_level:
            args.extend(["--log_level", params.log_level.value])
        if params.log_dir:
            args.extend(["--log_dir", params.log_dir])
        if params.no_progress:
            args.append("--no_progress")
        if params.no_banner:
            args.append("--no_banner")
        if getattr(params, "license", None):
            args.extend(["--license", params.license])
        if getattr(params, "license_file", None):
            args.extend(["--license_file", params.license_file])
        return args

    def _build_common_options(self, params) -> List[str]:
        """Build common option flags for sync/run commands (no auth/log_db)."""
        args = []
        if params.log_level:
            args.extend(["--log_level", params.log_level.value])
        if params.log_dir:
            args.extend(["--log_dir", params.log_dir])
        if params.no_progress:
            args.append("--no_progress")
        if params.no_banner:
            args.append("--no_banner")
        if getattr(params, "license", None):
            args.extend(["--license", params.license])
        if getattr(params, "license_file", None):
            args.extend(["--license_file", params.license_file])
        # NOTE: --env_name is NOT a valid flag for sync/sync[export]/sync[publish]/run.
        # The real lxpress CLI defines --env_name only on `config create` and
        # `config list` (verified against LakeXpress 0.3.5 --help and cli.py source:
        # add_common_args, which feeds these commands, has no --env_name).
        # It is emitted separately in _build_config_create / _build_config_list.
        return args

    def _build_logdb_init(self, params: LogdbInitParams) -> List[str]:
        """Legacy alias for lxdb init (0.4.0+ renamed the subcommand)."""
        return self._build_lxdb_init(params)

    def _build_logdb_drop(self, params: LogdbDropParams) -> List[str]:
        """Legacy alias for lxdb drop (0.4.0+ renamed the subcommand)."""
        return self._build_lxdb_drop(params)

    def _build_logdb_truncate(self, params: LogdbTruncateParams) -> List[str]:
        """Legacy alias for lxdb truncate (0.4.0+ renamed the subcommand)."""
        return self._build_lxdb_truncate(params)

    def _build_logdb_locks(self, params: LogdbLocksParams) -> List[str]:
        """Legacy alias for lxdb locks (0.4.0+ renamed the subcommand)."""
        return self._build_lxdb_locks(params)

    def _build_logdb_release_locks(self, params: LogdbReleaseLocksParams) -> List[str]:
        """Legacy alias for lxdb release-locks (0.4.0+ renamed the subcommand)."""
        return self._build_lxdb_release_locks(params)

    def _build_lxdb_init(self, params: LogdbInitParams) -> List[str]:
        """Build lxdb init command (0.3.0+)."""
        cmd = [str(self.binary_path), "lxdb", "init"]
        cmd.extend(self._build_global_options(params))
        return cmd

    def _build_lxdb_drop(self, params: LogdbDropParams) -> List[str]:
        """Build lxdb drop command (0.3.0+)."""
        cmd = [str(self.binary_path), "lxdb", "drop"]
        cmd.extend(self._build_global_options(params))
        if params.confirm:
            cmd.append("--confirm")
        return cmd

    def _build_lxdb_truncate(self, params: LogdbTruncateParams) -> List[str]:
        """Build lxdb truncate command (0.3.0+)."""
        cmd = [str(self.binary_path), "lxdb", "truncate"]
        cmd.extend(self._build_global_options(params))
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        if params.confirm:
            cmd.append("--confirm")
        return cmd

    def _build_lxdb_locks(self, params: LogdbLocksParams) -> List[str]:
        """Build lxdb locks command (0.3.0+)."""
        cmd = [str(self.binary_path), "lxdb", "locks"]
        cmd.extend(self._build_global_options(params))
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        return cmd

    def _build_lxdb_release_locks(self, params: LogdbReleaseLocksParams) -> List[str]:
        """Build lxdb release-locks command (0.3.0+)."""
        cmd = [str(self.binary_path), "lxdb", "release-locks"]
        cmd.extend(self._build_global_options(params))
        if params.max_age_hours is not None:
            cmd.extend(["--max_age_hours", str(params.max_age_hours)])
        if params.table_id:
            cmd.extend(["--table_id", params.table_id])
        if params.confirm:
            cmd.append("--confirm")
        return cmd

    def _build_config_create(self, params: ConfigCreateParams) -> List[str]:
        """Build config create command."""
        cmd = [str(self.binary_path), "config", "create"]
        cmd.extend(self._build_global_options(params))

        # Source
        cmd.extend(["--source_db_auth_id", params.source_db_auth_id])
        if params.source_db_name:
            cmd.extend(["--source_db_name", params.source_db_name])
        if params.source_schema_name:
            cmd.extend(["--source_schema_name", params.source_schema_name])

        # Filtering
        if params.include:
            cmd.extend(["-i", params.include])
        if params.exclude:
            cmd.extend(["-e", params.exclude])
        if params.min_rows is not None:
            cmd.extend(["--min_rows", str(params.min_rows)])
        if params.max_rows is not None:
            cmd.extend(["--max_rows", str(params.max_rows)])

        # Incremental
        if params.incremental_table:
            for inc in params.incremental_table:
                cmd.extend(["--incremental_table", inc])
        if params.incremental_safety_lag is not None:
            cmd.extend(["--incremental_safety_lag", str(params.incremental_safety_lag)])
        for spec in params.incremental_partition_config or []:
            cmd.extend(["--incremental_partition_config", spec])
        for option in ("safety_lag", "tz_column", "tz_value"):
            value = getattr(params, f"incremental_partition_{option}")
            if value is not None:
                cmd.extend([f"--incremental_partition_{option}", str(value)])

        # Storage
        if params.output_dir:
            cmd.extend(["--output_dir", params.output_dir])
        if params.target_storage_id:
            cmd.extend(["--target_storage_id", params.target_storage_id])
        if params.sub_path:
            cmd.extend(["--sub_path", params.sub_path])

        # FastBCP
        if params.fastbcp_dir_path:
            cmd.extend(["--fastbcp_dir_path", params.fastbcp_dir_path])
        if params.fastbcp_p is not None:
            cmd.extend(["-p", str(params.fastbcp_p)])
        if params.n_jobs is not None:
            cmd.extend(["--n_jobs", str(params.n_jobs)])
        if params.publish_n_jobs is not None:
            cmd.extend(["--publish_n_jobs", str(params.publish_n_jobs)])
        if params.parquet_row_group_size is not None:
            cmd.extend(
                ["--parquet_row_group_size", str(params.parquet_row_group_size)]
            )
        if params.compression_type:
            cmd.extend(["--compression_type", params.compression_type.value])
        if params.large_table_threshold is not None:
            cmd.extend(["--large_table_threshold", str(params.large_table_threshold)])
        if params.fastbcp_table_config:
            cmd.extend(["--fastbcp_table_config", params.fastbcp_table_config])

        # Publishing
        if params.publish_target:
            cmd.extend(["--publish_target", params.publish_target])
        if params.publish_method:
            cmd.extend(["--publish_method", params.publish_method.value])
        if params.publish_database_name:
            cmd.extend(["--publish_database_name", params.publish_database_name])
        if params.publish_schema_pattern:
            cmd.extend(["--publish_schema_pattern", params.publish_schema_pattern])
        if params.publish_table_pattern:
            cmd.extend(["--publish_table_pattern", params.publish_table_pattern])

        # Features
        if params.no_views:
            cmd.append("--no_views")
        if params.pk_constraints:
            cmd.append("--pk_constraints")
        if params.unbounded_number_type:
            cmd.extend(
                ["--unbounded_number_type", params.unbounded_number_type.value]
            )
        if params.generate_metadata:
            cmd.append("--generate_metadata")
        if params.manifest_name:
            cmd.extend(["--manifest_name", params.manifest_name])

        # Other
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        if params.error_action:
            cmd.extend(["--error_action", params.error_action.value])
        if params.env_name:
            cmd.extend(["--env_name", params.env_name])

        return cmd

    def _build_config_delete(self, params: ConfigDeleteParams) -> List[str]:
        """Build config delete command."""
        cmd = [str(self.binary_path), "config", "delete"]
        cmd.extend(self._build_global_options(params))
        cmd.extend(["--sync_id", params.sync_id])
        if params.confirm:
            cmd.append("--confirm")
        return cmd

    def _build_config_list(self, params: ConfigListParams) -> List[str]:
        """Build config list command."""
        cmd = [str(self.binary_path), "config", "list"]
        cmd.extend(self._build_global_options(params))
        if params.env_name:
            cmd.extend(["--env_name", params.env_name])
        return cmd

    def _build_sync(self, params: SyncParams) -> List[str]:
        """Build sync command."""
        cmd = [str(self.binary_path), "sync"]
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        if params.resume:
            cmd.append("--resume")
            if params.force:
                cmd.append("--force")
        if params.run_id:
            cmd.extend(["--run_id", params.run_id])
        if params.auth_file:
            cmd.extend(["-a", params.auth_file])
        if params.log_db_auth_id:
            cmd.extend(["--lxdb_auth_id", params.log_db_auth_id])
        if params.fastbcp_dir_path:
            cmd.extend(["--fastbcp_dir_path", params.fastbcp_dir_path])
        if params.quiet_fbcp:
            cmd.append("--quiet_fbcp")
        cmd.extend(self._build_common_options(params))
        return cmd

    def _build_sync_export(self, params: SyncExportParams) -> List[str]:
        """Build sync[export] command."""
        cmd = [str(self.binary_path), "sync[export]"]
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        if params.auth_file:
            cmd.extend(["-a", params.auth_file])
        if params.log_db_auth_id:
            cmd.extend(["--lxdb_auth_id", params.log_db_auth_id])
        if params.fastbcp_dir_path:
            cmd.extend(["--fastbcp_dir_path", params.fastbcp_dir_path])
        if params.quiet_fbcp:
            cmd.append("--quiet_fbcp")
        cmd.extend(self._build_common_options(params))
        return cmd

    def _build_sync_publish(self, params: SyncPublishParams) -> List[str]:
        """Build sync[publish] command."""
        cmd = [str(self.binary_path), "sync[publish]"]
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        if params.run_id:
            cmd.extend(["--run_id", params.run_id])
        if params.auth_file:
            cmd.extend(["-a", params.auth_file])
        if params.log_db_auth_id:
            cmd.extend(["--lxdb_auth_id", params.log_db_auth_id])
        cmd.extend(self._build_common_options(params))
        return cmd

    def _build_sync_reset_partition(
        self, params: SyncResetPartitionParams
    ) -> List[str]:
        """Build sync[reset_partition] command."""
        cmd = [str(self.binary_path), "sync[reset_partition]"]
        cmd.extend(["--sync_id", params.sync_id, "--table", params.table])
        if params.all_partitions:
            cmd.append("--all_partitions")
        else:
            cmd.extend(["--partition_values", params.partition_values])
        cmd.extend(self._build_global_options(params))
        return cmd

    def _build_run(self, params: RunParams) -> List[str]:
        """Build run command."""
        cmd = [str(self.binary_path), "run"]
        cmd.extend(["-c", params.config])
        if params.auth_file:
            cmd.extend(["-a", params.auth_file])
        if params.log_db_auth_id:
            cmd.extend(["--lxdb_auth_id", params.log_db_auth_id])
        cmd.extend(self._build_common_options(params))
        return cmd

    def _build_status(self, params: StatusParams) -> List[str]:
        """Build status command."""
        cmd = [str(self.binary_path), "status"]
        cmd.extend(self._build_global_options(params))
        if params.sync_id:
            cmd.extend(["--sync_id", params.sync_id])
        if params.run_id:
            cmd.extend(["--run_id", params.run_id])
        if params.verbose:
            cmd.append("--verbose")
        return cmd

    def _build_cleanup(self, params: CleanupParams) -> List[str]:
        """Build cleanup command."""
        cmd = [str(self.binary_path), "cleanup"]
        cmd.extend(self._build_global_options(params))
        cmd.extend(["--sync_id", params.sync_id])
        if params.older_than:
            cmd.extend(["--older-than", params.older_than])
        if params.status:
            cmd.extend(["--status", params.status.value])
        if params.dry_run:
            cmd.append("--dry-run")
        return cmd


def get_supported_capabilities() -> Dict[str, Any]:
    """
    Get supported source databases, log databases, storage backends,
    publishing targets, compression types, and available commands.

    Returns:
        Dictionary with all supported capabilities
    """
    return {
        "Source Databases": [
            "SQL Server (sqlserver)",
            "PostgreSQL (postgresql)",
            "Oracle (oracle)",
            "MySQL (mysql)",
            "MariaDB (mariadb)",
            "SAP HANA (saphana)",
            "Teradata (teradata, 0.4.0+)",
            'IBM Db2 for LUW (db2, 0.6.14+; "ds_type": "db2" in the credentials file)',
            'IBM Netezza (netezza, 0.6.14+; "ds_type": "netezza" in the credentials file)',
        ],
        "Source Extraction (0.6.3+)": [
            "SQL Server, PostgreSQL, Teradata: FastBCP ADBC driver by default; "
            '"use_adbc": false on the source entry of the credentials file selects the native driver',
            'Oracle: native driver by default; "use_adbc": true selects ADBC (recommended when publishing to Snowflake)',
            "MySQL, MariaDB, SAP HANA: native driver only",
            'Db2 (0.6.14+): ADBC only (adbc_db2, FastBCP 1.7.0+); "use_adbc": false is refused',
            'Netezza (0.6.14+): ADBC by default (adbc_netezza); "use_adbc": false selects the native nzsql connector',
        ],
        "Log Databases": [
            "SQL Server (sqlserver)",
            "PostgreSQL (postgresql)",
            "MySQL (mysql)",
            "MariaDB (mariadb)",
            "SQLite (sqlite)",
            "DuckDB (duckdb)",
        ],
        "Storage Backends": [
            "Local filesystem (local)",
            "AWS S3 (s3)",
            "S3-compatible (s3compatible)",
            "Google Cloud Storage (gcs)",
            "Azure ADLS Gen2 (azure_adls)",
            "OneLake (onelake)",
        ],
        "Publishing Targets": [
            "Snowflake (snowflake)",
            "Databricks (databricks)",
            "Microsoft Fabric (fabric)",
            "BigQuery (bigquery)",
            "MotherDuck (motherduck)",
            "AWS Glue (glue)",
            "DuckLake (ducklake)",
            "Amazon Redshift (redshift, 0.4.0+ - supports internal COPY or external Spectrum)",
        ],
        "Compression Types": [
            "Zstd",
            "Snappy",
            "Gzip",
            "Lz4 (deprecated LZ4 framing; DuckDB, so MotherDuck and DuckLake, refuses it)",
            "Lz4Raw (0.6.16+, Parquet LZ4_RAW codec)",
            "None",
        ],
        "Commands": {
            "lxdb init": "Create the metadata database schema (0.4.0+; renamed from logdb init)",
            "lxdb drop": "Drop the metadata database schema",
            "lxdb truncate": "Clear all data from the metadata database, keep schema",
            "lxdb locks": "Show currently locked tables",
            "lxdb release-locks": "Release stale or stuck locks",
            "config create": "Create a new sync configuration",
            "config delete": "Delete an existing sync configuration",
            "config list": "List all sync configurations",
            "sync": "Execute full sync (export + publish; 0.7.0+ publishes each table as soon as it is exported on Snowflake)",
            "sync --resume": "Finish an incomplete run (--force, 0.7.0+: a run left 'running' by a process that is gone)",
            "sync[export]": "Execute export step only",
            "sync[publish]": "Execute publish step only",
            "sync[reset_partition]": "Mark tags of a partition-level table for reload by the next sync (0.7.1+)",
            "run": "Legacy YAML-driven execution (0.4.0+ prefers config create + sync)",
            "status": "Query sync/run status",
            "cleanup": "Remove orphaned or stale runs",
            "(legacy aliases)": "logdb_init/drop/truncate/locks/release_locks still accepted and routed to lxdb * (0.4.0+)",
        },
    }


# Physical row locator FastBCP uses to split a table above
# --large_table_threshold: LakeXpress sent these names as --method up to 0.6.15
# and sends Physical from 0.6.16, which FastBCP resolves to the same locator.
# Netezza (0.6.14+) is split by data slice and is not listed here. The other
# sources are read by a single thread unless --fastbcp_table_config sets a
# key-based method.
_PHYSICAL_SPLIT_METHODS = {
    "postgresql": "Ctid",
    "sqlserver": "Physloc",
    "oracle": "Rowid",
}


def suggest_workflow(
    source_type: str,
    destination: str,
    publish_target: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Suggest an ordered workflow of LakeXpress commands based on use case.

    Args:
        source_type: Source database type (e.g., 'sqlserver', 'postgresql')
        destination: Storage destination (e.g., 'local', 's3', 'azure_adls')
        publish_target: Optional publishing target (e.g., 'snowflake', 'databricks')

    Returns:
        Dictionary with ordered workflow steps and example parameters
    """
    steps = []

    # Step 1: Initialize metadata database (first-time setup only)
    steps.append(
        {
            "step": 1,
            "command": "lxdb init",
            "description": "Initialize the metadata database schema (first-time setup only; renamed from logdb init in 0.4.0)",
            "example": (
                "LakeXpress lxdb init -a auth.json --lxdb_auth_id export_db"
            ),
        }
    )

    # Step 2: Create sync configuration
    config_desc = f"Create sync configuration for {source_type} source"
    config_example = (
        "LakeXpress config create -a auth.json --lxdb_auth_id export_db "
        "--source_db_auth_id source_db"
    )
    if destination == "local":
        config_example += " --output_dir ./exports"
        config_desc += " with local storage"
    else:
        config_example += f" --target_storage_id {destination}_storage"
        config_desc += f" with {destination} storage"

    if publish_target:
        config_example += f" --publish_target {publish_target}_target"
        config_desc += f" and {publish_target} publishing"

    steps.append(
        {
            "step": 2,
            "command": "config create",
            "description": config_desc,
            "example": config_example,
        }
    )

    # Step 3: Execute sync
    if publish_target:
        steps.append(
            {
                "step": 3,
                "command": "sync",
                "description": "Execute full sync (export + publish)",
                "example": "LakeXpress sync --sync_id <sync_id>",
            }
        )
        steps.append(
            {
                "step": "3a",
                "command": "sync[export] + sync[publish]",
                "description": "Alternative: run export and publish separately",
                "example": (
                    "LakeXpress 'sync[export]' --sync_id <sync_id>\n"
                    "LakeXpress 'sync[publish]' --sync_id <sync_id>"
                ),
            }
        )
    else:
        steps.append(
            {
                "step": 3,
                "command": "sync[export]",
                "description": "Execute export only (no publishing target configured)",
                "example": "LakeXpress 'sync[export]' --sync_id <sync_id>",
            }
        )

    # Step 4: Check status
    steps.append(
        {
            "step": 4,
            "command": "status",
            "description": "Check the status of the sync run",
            "example": "LakeXpress status -a auth.json --lxdb_auth_id export_db --sync_id <sync_id>",
        }
    )

    # Version notes that change what the user must prepare (0.6.0+)
    notes = [
        "LakeXpress 0.6.0+ needs a license file, also for the free 30-day trial "
        "(exit code 13 without one). It is read from LAKEXPRESS_LICENSE, "
        "--license, --license_file, ~/.lakexpress/license.lic (Linux), "
        "%APPDATA%\\LakeXpress\\license.lic (Windows) or ./license.lic. The same "
        "file licenses the FastBCP bundled in engine/."
    ]
    source = source_type.lower()
    if source in ("sqlserver", "postgresql", "teradata"):
        notes.append(
            "LakeXpress 0.6.3+ extracts this source through FastBCP's ADBC driver "
            'by default. Set "use_adbc": false on the source entry of the '
            "credentials file (next to ds_type) to use the native driver. Some "
            "Parquet types differ between the two (time-zone-aware timestamps "
            "are UTC and microseconds are kept through ADBC)."
        )
    elif source == "oracle":
        note = (
            'Oracle is extracted with the native driver unless "use_adbc": true '
            "is set on the source entry of the credentials file (next to ds_type)."
        )
        if (publish_target or "").lower() == "snowflake":
            note += (
                " For Snowflake, ADBC is recommended (0.6.5+): the native driver "
                "truncates TIMESTAMP to milliseconds and writes TIMESTAMP WITH "
                "TIME ZONE as text. A NUMBER declared without precision is "
                "published as NUMBER(38,18), rounded beyond the 18th decimal "
                "place; config create --unbounded_number_type varchar keeps every "
                "digit, and decimal_strict fails the export on a value that does "
                "not fit (needs ADBC)."
            )
        notes.append(note)
        notes.append(
            "Oracle: a table above --large_table_threshold is split between "
            "--fastbcp_p threads by ROWID (the Rowid method, sent as Physical "
            "from LakeXpress 0.6.16), which needs "
            "SELECT_CATALOG_ROLE on the source user: FastBCP reads the extents "
            "of the table from DBA_EXTENTS, DBA_SEGMENTS and DBA_OBJECTS to "
            "build the ROWID ranges (SELECT on these three views is enough). "
            "Without it the table fails with 'The user must have "
            "SELECT_CATALOG_ROLE' (ORA-00942). To do without the role, set "
            "--fastbcp_table_config 'SCHEMA.TABLE:None::1' (single thread) or "
            "a key-based method such as Ntile. Tables below the threshold and "
            "syncs with --fastbcp_p 1 do not need the role. Up to LakeXpress "
            "0.6.8 an incremental table (--incremental_table) is always read "
            "by a single thread unless a key-based method is set, so it does "
            "not need the role; LakeXpress 0.6.9+ splits it with Rowid like a "
            "full export, and it then needs the role too: an incremental sync "
            "that worked without the role fails on its large tables after the "
            "upgrade, so grant the role or set None::1 for these tables first."
        )
        notes.append(
            "Oracle, incremental on ORA_ROWSCN: from LakeXpress 0.7.1 (not "
            "released yet) the upper bound is the current SCN of the database, "
            "read once per run, instead of MAX(ORA_ROWSCN), which scans the "
            "table. It needs SELECT on SYS.V_$DATABASE (or "
            "SELECT_CATALOG_ROLE) or EXECUTE on SYS.DBMS_FLASHBACK on the "
            "source user: without either, the run logs a WARNING and keeps "
            "MAX(ORA_ROWSCN). The watermark then moves on every run. Unless "
            "the table was created with ROWDEPENDENCIES, ORA_ROWSCN is kept "
            "per block: rows that did not change are exported again, so use "
            "upsert or delete_insert, not append (e.g. --incremental_table "
            "'SALES.ORDERS:ORA_ROWSCN:bigint!upsert')."
        )
    if source in _PHYSICAL_SPLIT_METHODS:
        locator = _PHYSICAL_SPLIT_METHODS[source]
        notes.append(
            "LakeXpress 0.6.9+ splits a table above --large_table_threshold "
            "set with --incremental_table between the --fastbcp_p threads, "
            f"with the {locator} method, like a "
            "full export of that table, for the baseline and for the "
            "increments (up to 0.6.8 it is read by a single thread unless a "
            "key-based method is set). A run of such a table holds one file "
            "per thread, and some can be empty. "
            "To keep a single thread for a table, set --fastbcp_table_config "
            "'SCHEMA.TABLE:None::1'."
        )
        notes.append(
            "LakeXpress 0.6.16+ sends --method Physical to FastBCP, which "
            f"resolves it to {locator} for this source (FastBCP logs "
            f"'Physical ({locator})'); up to 0.6.15 it sent {locator} by name. "
            "In --fastbcp_table_config, set Physical from 0.6.14 and "
            f"{locator} on older versions: before 0.6.14 LakeXpress stored "
            "the method FastBCP prints (Physical (" + locator + ")) and a "
            "re-run of the job can pass it back, which FastBCP refuses. "
            f"{locator} is still accepted and sent as Physical from 0.6.16. "
            "FastBCP deprecated the Ctid, Rowid and Physloc names in 1.4 and "
            "announces their removal in 2.0."
        )
    elif source in ("db2", "netezza"):
        notes.append(
            f"The {source} source needs LakeXpress 0.6.14+. It is set in the "
            f'credentials file with "ds_type": "{source}", "auth_mode": '
            '"classic", server, database, username and password. LakeXpress '
            "runs its metadata queries through the ADBC driver embedded in "
            "its binary, so the license needs the ADBC driver block, also "
            "for the native connector: without it the run exits 13."
        )
        if source == "db2":
            notes.append(
                "Db2 for LUW only (not Db2 for i or z/OS); port 50000 by "
                "default, TLS off by default (sslmode disable, require, "
                "verify-ca, verify-full, with sslrootcert; Db2 serves TLS on "
                'a separate port). FastBCP exports through adbc_db2: "use_adbc": '
                "false is refused (exit 10), and a FastBCP older than 1.7.0 "
                "given with --fastbcp_dir_path stops the run with exit 34. "
                "Schema and table names are matched as the catalog stores "
                "them (upper case unless created quoted); only base tables "
                "are exported. A large table is exported on one stream unless "
                "--fastbcp_table_config sets RangeId, Ntile, Random, "
                "DataDriven, Timepartition or DBPartition (Physical is "
                "replaced by None with a warning in 0.6.16). A table with a "
                "TIME column cannot be published to DuckLake."
            )
        else:
            notes.append(
                "Netezza: not yet run by LakeXpress against a Netezza server. "
                "Port 5480 by default; a connection sees one database. FastBCP "
                'exports through adbc_netezza by default, or nzsql with "use_adbc": '
                "false, which accepts sslmode prefer only (another mode is "
                "refused, exit 10). A large table is exported with --method "
                "Physical, one file per data slice (<table>_chunk_NNN.parquet); "
                "--fastbcp_p only limits how many slices are read at once. "
                "Fixed-length BINARY(n) columns cannot be read by the ADBC driver."
            )
    if destination != "local":
        notes.append(
            "From LakeXpress 0.6.11, after the export of a table LakeXpress "
            "lists its folder and deletes the files an earlier export left "
            "there: the storage credentials need the right to list and to "
            "delete files, not only to write them (s3:ListBucket and "
            "s3:DeleteObject on S3; storage.objects.list and "
            "storage.objects.delete on GCS, so Storage Object User rather than "
            "Storage Object Creator). Without it the table fails ('Could not "
            "list the folder' or 'Could not delete') and the run exits 40 or 41."
        )
    notes.append(
        "LakeXpress 0.6.11 to 0.6.14 fail every DataDriven or Timepartition "
        "export set in --fastbcp_table_config ('The files written for ... are "
        "in N folders', exit code 41) although FastBCP wrote the files: use "
        "0.6.15+ for these methods."
    )
    notes.append(
        "From LakeXpress 0.6.10 an incremental table is written to "
        "<sub_path>/<schema>/<table>/<run folder>/ (the run folder was above "
        "the schema folder before); files already exported are not moved."
    )
    if (publish_target or "").lower() in ("motherduck", "ducklake"):
        notes.append(
            "DuckDB, which reads the files for MotherDuck and DuckLake, "
            "refuses the deprecated Lz4 codec: use --compression_type Lz4Raw "
            "(LakeXpress 0.6.16+), Zstd or Snappy."
        )
    if (publish_target or "").lower() == "motherduck":
        notes.append(
            "MotherDuck: before LakeXpress 0.6.16 a view or table over a "
            "DataDriven or Timepartition export fails with 'No files found' "
            "(the files are in partition sub-folders), and a DataDriven export "
            "on cloud storage is read from the folder of one partition value "
            "only. 0.6.16 reads <table folder>/**/*.parquet."
        )
    if (publish_target or "").lower() == "snowflake":
        notes.append(
            "LakeXpress 0.6.6+ opens every Snowflake session with TIMEZONE = 'UTC', "
            "so timestamps without a time zone keep the source wall clock. Use "
            "0.6.8+ for incremental tables published to Snowflake (append, upsert "
            "and delete_insert were fixed in that version)."
        )
        notes.append(
            "From LakeXpress 0.7.0, sync on Snowflake publishes each table as soon "
            "as its export completes, and its watermark moves right after. "
            "config create --publish_n_jobs N (1 to 256, default: --n_jobs) sets "
            "how many tables are published at the same time, each on its own "
            "Snowflake connection. sync[export], sync[publish] and run keep the "
            "two steps. When the publish cannot be set up, the exports still run, "
            "nothing is published and the exit code is 46 (47 with failed exports)."
        )
    if (publish_target or "").lower() in ("redshift", "databricks", "fabric"):
        notes.append(
            "Redshift, Databricks (managed tables) and Fabric Warehouse: from "
            "LakeXpress 0.7.0 each run of an incremental table adds its rows to "
            "the table. Before, the table held only the rows of its last run."
        )
        if publish_target.lower() == "databricks":
            notes.append(
                "Databricks external tables still show the last run of an "
                "incremental table only (LakeXpress logs a warning): use "
                "--publish_method internal to keep every increment."
            )
        elif publish_target.lower() == "redshift":
            notes.append(
                "Redshift external tables (0.7.0+) read the whole folder of an "
                "incremental table. After a watermark reset, delete the folders of "
                "the earlier baseline: the publish is refused while they remain."
            )
    if publish_target:
        notes.append(
            "From LakeXpress 0.7.0, a sync that exits 40 (some tables failed) "
            "still publishes the tables it exported and moves their watermarks; "
            "run sync --resume to finish the others (47 when a publish failed too)."
        )
        notes.append(
            "From LakeXpress 0.6.8, the incremental watermark of a table moves "
            "when the table is published, not when it is exported: a run that was "
            "exported but not published is read again from the source. With "
            "sync[export] then sync[publish], two exports with no publish in "
            "between overlap: publish the latest run, as sync[publish] does by "
            "default."
        )

    notes.append(
        "After a crash or a kill, sync --resume finishes the latest incomplete "
        "run (--run_id picks another one). From LakeXpress 0.7.0 a run still "
        "marked running is refused with exit code 1, and the message prints the "
        "command to use: sync --resume --force, only when no other process is "
        "running it. --resume with nothing to resume, or with an unknown --run_id, "
        "exits 45 (it was 1)."
    )
    notes.append(
        "Parquet row groups: config create --parquet_row_group_size ROWS (1 to "
        "100000000, LakeXpress 0.7.0+) is saved with the sync and applies to "
        "every run, --resume included. Without it, FASTBCP_RGSIZE exported in the "
        "shell applies, or else the FastBCP default. On a LakeXpress database "
        "created before 0.7.0, the first use of this option (or of "
        "--publish_n_jobs) fails with the ALTER TABLE statement to run."
    )

    return {
        "source_type": source_type,
        "destination": destination,
        "publish_target": publish_target,
        "steps": steps,
        "notes": notes,
        "parallelism_note": (
            "To configure parallelism in LakeXpress, use config create parameters: "
            "--fastbcp_p <degree> for global parallelism, or "
            "--fastbcp_table_config 'schema.table:method:key:degree;...' for per-table overrides. "
            "Available methods: None, Physical, Ntile, RangeId, Random, DataDriven, Timepartition, DBPartition. "
            "Physical (LakeXpress 0.6.14+) splits by physical row location (PostgreSQL, SQL Server, Oracle, Netezza); "
            "the older names Ctid, Rowid and Physloc, to use before 0.6.14, are still accepted and are sent as Physical from LakeXpress 0.6.16. "
            "--fastbcp_p 0 (every core) and -N (cores divided by N) need LakeXpress 0.6.16+. "
            "LakeXpress does NOT have --parallelmethod or --parallelkey flags."
        ),
    }
