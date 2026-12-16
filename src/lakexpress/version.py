"""
Version capabilities registry for LakeXpress.

This module defines the version registry mapping LakeXpress versions
to their known capabilities (supported source databases, log databases,
storage backends, publish targets, compression types, and feature flags).
"""

from dataclasses import dataclass, replace
from typing import Dict, FrozenSet, Optional

from ..base.version_detector import ToolVersion


@dataclass(frozen=True)
class VersionCapabilities:
    """Capabilities available in a specific LakeXpress version."""

    source_databases: FrozenSet[str]
    log_databases: FrozenSet[str]
    storage_backends: FrozenSet[str]
    publish_targets: FrozenSet[str]
    compression_types: FrozenSet[str]
    commands: FrozenSet[str]
    supports_no_banner: bool = False
    supports_version_flag: bool = False
    supports_incremental: bool = False
    supports_cleanup: bool = False
    supports_quiet_fbcp: bool = False
    supports_no_progress: bool = False
    supports_resume: bool = False
    supports_license: bool = False
    supports_env_name: bool = False
    # The local sync registry (~/.lakexpress/syncs.json) was removed in v0.4.0,
    # so -a, --lxdb_auth_id, and --sync_id are mandatory on every sync call.
    # Pre-0.4 versions defaulted to True (registry-backed); 0.4+ flips this off.
    supports_sync_registry: bool = True
    # 0.6.0+ does not run without a licence file: the build-date trial is gone
    # and the free trial is a 30-day licence file. Every command except
    # --help / --version exits 13 without one.
    requires_license: bool = False
    # 0.6.5+: config create --unbounded_number_type {decimal,varchar,decimal_strict}
    # (Oracle NUMBER without precision, published to Snowflake).
    supports_unbounded_number_type: bool = False
    # 0.6.16+: -p / fastbcp_p 0 (every core) and -N (cores divided by N) are
    # passed to FastBCP; earlier versions ran every value below 2 on one stream.
    supports_auto_parallel_degree: bool = False
    # 0.6.16+: LakeXpress sends --method Physical to FastBCP, never Ctid, Rowid
    # or Physloc (still accepted in --fastbcp_table_config and sent as Physical).
    sends_physical_method: bool = False
    # 0.6.16+: --log_level DEBUG also runs FastBCP with --loglevel Debug.
    supports_fastbcp_debug_log: bool = False
    # 0.6.11 to 0.6.14: a DataDriven or Timepartition export fails (exit 41)
    # after FastBCP wrote its files in partition folders; fixed in 0.6.15.
    partitioned_export_broken: bool = False
    # 0.6.14+: the method stored on a job is the name --method accepts; before,
    # LakeXpress stored what FastBCP prints ("Physical (Ctid)"), so a job set
    # to Physical in --fastbcp_table_config could fail when run again.
    supports_physical_in_table_config: bool = False
    # 0.7.0+: config create --publish_n_jobs 1..256 (tables published at once by
    # the per-table publish of sync on Snowflake).
    supports_publish_n_jobs: bool = False
    # 0.7.0+: config create --parquet_row_group_size 1..100000000.
    supports_parquet_row_group_size: bool = False
    # 0.7.0+: sync --resume --force takes over a run left "running" by a
    # process that is gone.
    supports_resume_force: bool = False
    # 0.7.0+: sync publishes each table as soon as its export completes
    # (Snowflake only).
    publishes_per_table: bool = False
    # 0.7.0+: an incremental table on Redshift, Databricks (managed) or Fabric
    # Warehouse gets every increment; before, it held the rows of its last run.
    keeps_every_increment: bool = False
    # 0.7.1+: the upper bound of an Oracle ORA_ROWSCN incremental table is the
    # current SCN instead of MAX(ORA_ROWSCN), a full scan.
    supports_oracle_scn_bound: bool = False
    # 0.7.1+: config create --incremental_partition_config (one watermark per tag)
    # and sync[reset_partition].
    supports_partition_sync: bool = False


# Static version registry: version string -> capabilities
VERSION_REGISTRY: Dict[str, VersionCapabilities] = {
    "0.2.8": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "mariadb",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "logdb_init",
                "logdb_drop",
                "logdb_truncate",
                "logdb_locks",
                "logdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
    ),
    "0.2.9": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "mariadb",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "logdb_init",
                "logdb_drop",
                "logdb_truncate",
                "logdb_locks",
                "logdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
    ),
    "0.3.0": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
    ),
    "0.4.0": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",  # legacy in 0.4.0+
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    "0.4.1": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    "0.4.2": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    "0.4.3": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    # 0.4.4: supply-chain/release-pipeline hardening (SBOM-in-zip, TruffleHog gate,
    # private full-zip ACLs, prerelease gating). No CLI surface change vs 0.4.3.
    "0.4.4": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    # 0.4.5: write-strategy routing (append/upsert/delete_insert now honoured on
    # every publish target, pre-flight rejection of unsupported combos), security
    # hardening (FastBCP argv/shell=False, mssql TLS verification by default --
    # set "trust_server_certificate": true for self-signed certs), opt-in
    # "use_adbc" credential flag for mssql/pgsql sources. No CLI surface change.
    "0.4.5": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    # 0.4.7: Linux onefile OpenSSL pairing fix + Windows build toolchain fix
    # (0.4.6 was rolled into 0.4.7 and never tagged). No CLI surface change.
    "0.4.7": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    # 0.4.8: SQL Server pymssql fallback placeholder fix; reverted identifier-
    # quoting changes. No CLI surface change.
    "0.4.8": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    # 0.4.9: trial-expiry build fix; relative --output_dir now resolved to an
    # absolute path (was written under the FastBCP engine/ dir); --version
    # prints the build date. No new flags.
    "0.4.9": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
    # 0.4.10: fixes the dev version string reported by 0.4.9 binaries.
    # No CLI surface change.
    "0.4.10": VersionCapabilities(
        source_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "oracle",
                "mysql",
                "mariadb",
                "saphana",
                "teradata",
            ]
        ),
        log_databases=frozenset(
            [
                "sqlserver",
                "postgresql",
                "mysql",
                "sqlite",
                "duckdb",
            ]
        ),
        storage_backends=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "gcs",
                "azure_adls",
                "onelake",
            ]
        ),
        publish_targets=frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
                "redshift",
            ]
        ),
        compression_types=frozenset(
            [
                "Zstd",
                "Snappy",
                "Gzip",
                "Lz4",
                "None",
            ]
        ),
        commands=frozenset(
            [
                "lxdb_init",
                "lxdb_drop",
                "lxdb_truncate",
                "lxdb_locks",
                "lxdb_release_locks",
                "config_create",
                "config_delete",
                "config_list",
                "sync",
                "sync_export",
                "sync_publish",
                "run",
                "status",
                "cleanup",
            ]
        ),
        supports_no_banner=True,
        supports_version_flag=True,
        supports_incremental=True,
        supports_cleanup=True,
        supports_quiet_fbcp=True,
        supports_no_progress=True,
        supports_resume=True,
        supports_license=True,
        supports_env_name=True,
        supports_sync_registry=False,
    ),
}

# 0.5.0: exit codes reflect the cause (FastBCP not found = 30, too old = 34),
# FastBCP engine check before each export. No CLI surface change.
VERSION_REGISTRY["0.5.0"] = replace(VERSION_REGISTRY["0.4.10"])

# 0.6.0: a licence file is required (also for the free trial), one package per
# platform with FastBCP bundled in engine/, the binary returns its exit codes.
# 0.6.1: bug and security fixes.
# 0.6.2: exit codes 41 and 44-47, FastBCP 1.4.0 minimum, --log_dir honoured.
# 0.6.3: ADBC extraction by default for SQL Server, PostgreSQL and Teradata
#        ("use_adbc" in the credentials file, not on the command line).
# 0.6.4: security fix.
# No CLI surface change in any of them.
for _version in ("0.6.0", "0.6.1", "0.6.2", "0.6.3", "0.6.4"):
    VERSION_REGISTRY[_version] = replace(
        VERSION_REGISTRY["0.5.0"], requires_license=True
    )

# 0.6.5: config create --unbounded_number_type; Oracle to Snowflake column
# types changed; FastBCP 1.6.8 bundled.
VERSION_REGISTRY["0.6.5"] = replace(
    VERSION_REGISTRY["0.6.4"], supports_unbounded_number_type=True
)

# 0.6.6: Snowflake sessions opened with TIMEZONE = 'UTC'; FastBCP launched
#        through its absolute path (Windows).
# 0.6.7: cleanup fix (RUN_DELETE_FAILED on a run with exported files).
# 0.6.8: incremental watermark moved at publish, not at export, for a sync with
#        a publish target; Snowflake incremental fixes (append, upsert,
#        delete_insert); exit code 43 when an export job cannot be created.
# 0.6.9: a large table set with --incremental_table is split between the
#        FastBCP threads like a full export (Ctid, Rowid, Physloc), so on
#        Oracle it now needs SELECT_CATALOG_ROLE; a run of more than 100
#        tables with --n_jobs > 1 no longer reports exported tables as failed.
# No CLI surface change in any of them; FastBCP 1.6.8 still bundled.
# 0.6.10: incremental run folders moved inside the table folder
#         (<sub_path>/<schema>/<table>/<run folder>/); a table whose watermark
#         cannot be locked is a failed table.
for _version in ("0.6.6", "0.6.7", "0.6.8", "0.6.9", "0.6.10"):
    VERSION_REGISTRY[_version] = replace(VERSION_REGISTRY["0.6.5"])

# 0.6.11: the files an earlier export left in the folder of a table are
#         deleted, so the storage credentials need the list and delete rights;
#         this step refused the partition folders of DataDriven and
#         Timepartition exports (exit 41) until 0.6.15.
# 0.6.12: FastBCP 1.7.1 bundled (was 1.6.8); no CLI surface change.
for _version in ("0.6.11", "0.6.12"):
    VERSION_REGISTRY[_version] = replace(
        VERSION_REGISTRY["0.6.10"], partitioned_export_broken=True
    )

# 0.6.14 (there is no 0.6.13): IBM Db2 for LUW ("ds_type": "db2", ADBC only,
# FastBCP 1.7.0+) and IBM Netezza ("ds_type": "netezza") sources, set in the
# credentials file; exit code 48 when the CDM metadata is incomplete.
VERSION_REGISTRY["0.6.14"] = replace(
    VERSION_REGISTRY["0.6.12"],
    source_databases=VERSION_REGISTRY["0.6.12"].source_databases
    | frozenset(["db2", "netezza"]),
    supports_physical_in_table_config=True,
)

# 0.6.15: DataDriven and Timepartition exports work again.
VERSION_REGISTRY["0.6.15"] = replace(
    VERSION_REGISTRY["0.6.14"], partitioned_export_broken=False
)

# 0.6.16: --compression_type Lz4Raw; -p 0 and negative degrees (-1023..1023);
# --log_level DEBUG makes FastBCP log at Debug; --method Physical sent instead
# of Ctid, Rowid and Physloc; MotherDuck reads the partition folders.
VERSION_REGISTRY["0.6.16"] = replace(
    VERSION_REGISTRY["0.6.15"],
    compression_types=VERSION_REGISTRY["0.6.15"].compression_types
    | frozenset(["Lz4Raw"]),
    supports_auto_parallel_degree=True,
    sends_physical_method=True,
    supports_fastbcp_debug_log=True,
)

# 0.7.0: --publish_n_jobs, --parquet_row_group_size, sync --resume --force;
# per-table publish on Snowflake; increments added to the Redshift, Databricks
# and Fabric Warehouse tables. FastBCP 1.7.1 still bundled.
VERSION_REGISTRY["0.7.0"] = replace(
    VERSION_REGISTRY["0.6.16"],
    supports_publish_n_jobs=True,
    supports_parquet_row_group_size=True,
    supports_resume_force=True,
    publishes_per_table=True,
    keeps_every_increment=True,
)

# 0.7.1: FastBCP 1.8.1 bundled (was 1.7.1); ORA_ROWSCN bound from the current
# SCN; partition-level incremental sync (--incremental_partition_*,
# sync[reset_partition]).
VERSION_REGISTRY["0.7.1"] = replace(
    VERSION_REGISTRY["0.7.0"],
    commands=VERSION_REGISTRY["0.7.0"].commands | frozenset(["sync_reset_partition"]),
    supports_oracle_scn_bound=True,
    supports_partition_sync=True,
)

# Publish targets whose incremental tables lost the earlier increments before 0.7.0
_LAST_RUN_ONLY_TARGETS = {
    "redshift": "Redshift",
    "databricks": "Databricks",
    "fabric": "Fabric Warehouse",
}

# Methods of --fastbcp_table_config that write one folder per partition
_PARTITIONED_METHODS = ("datadriven", "timepartition")


def _table_config_methods(table_config: str) -> list[str]:
    """Methods named in a 'schema.table:method:key:degree;...' string, lower case."""
    methods = []
    for entry in (table_config or "").split(";"):
        parts = entry.strip().split(":")
        if len(parts) >= 2 and parts[1].strip():
            methods.append(parts[1].strip().lower())
    return methods


def check_version_compatibility(
    command: str,
    params: dict,
    capabilities: VersionCapabilities,
    detected_version: Optional[ToolVersion],
) -> list[str]:
    """Check for version-gated features and return warning strings.

    Args:
        command: The command type (e.g. "sync", "sync_export", "config_create")
        params: The parameters dict for that command
        capabilities: Resolved capabilities for the detected version
        detected_version: The detected LakeXpress version, or None

    Returns:
        List of warning strings (empty if all OK)
    """
    warnings: list[str] = []

    # quiet_fbcp requires LakeXpress 0.2.9+
    if command in ("sync", "sync_export") and params.get("quiet_fbcp"):
        if not capabilities.supports_quiet_fbcp:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"--quiet_fbcp requires LakeXpress 0.2.9+, "
                f"but detected version is {ver_str}"
            )

    # --no_progress requires LakeXpress 0.3.0+
    if params.get("no_progress"):
        if not capabilities.supports_no_progress:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"--no_progress requires LakeXpress 0.3.0+, "
                f"but detected version is {ver_str}"
            )

    # --resume requires LakeXpress 0.3.0+
    if command == "sync" and params.get("resume"):
        if not capabilities.supports_resume:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"--resume requires LakeXpress 0.3.0+, "
                f"but detected version is {ver_str}"
            )

    # --license requires LakeXpress 0.3.0+
    if params.get("license"):
        if not capabilities.supports_license:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"--license requires LakeXpress 0.3.0+, "
                f"but detected version is {ver_str}"
            )

    # --env_name requires LakeXpress 0.3.0+
    if params.get("env_name"):
        if not capabilities.supports_env_name:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"--env_name requires LakeXpress 0.3.0+, "
                f"but detected version is {ver_str}"
            )

    # --unbounded_number_type requires LakeXpress 0.6.5+
    unbounded = params.get("unbounded_number_type")
    if command == "config_create" and unbounded:
        if not capabilities.supports_unbounded_number_type:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"--unbounded_number_type requires LakeXpress 0.6.5+, "
                f"but detected version is {ver_str}"
            )

    # Options of LakeXpress 0.7.0+
    for wanted, option, supported in (
        (
            command == "config_create" and params.get("publish_n_jobs") is not None,
            "--publish_n_jobs",
            capabilities.supports_publish_n_jobs,
        ),
        (
            command == "config_create"
            and params.get("parquet_row_group_size") is not None,
            "--parquet_row_group_size",
            capabilities.supports_parquet_row_group_size,
        ),
        (
            command == "sync" and params.get("force"),
            "--force (with --resume)",
            capabilities.supports_resume_force,
        ),
    ):
        if wanted and not supported:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"{option} requires LakeXpress 0.7.0+, "
                f"but detected version is {ver_str}"
            )

    # Partition-level sync requires LakeXpress 0.7.1+
    if not capabilities.supports_partition_sync and (
        command == "sync_reset_partition"
        or (command == "config_create" and params.get("incremental_partition_config"))
    ):
        ver_str = str(detected_version) if detected_version else "unknown"
        option = (
            "sync[reset_partition]"
            if command == "sync_reset_partition"
            else "--incremental_partition_config"
        )
        warnings.append(
            f"{option} requires LakeXpress 0.7.1+, but detected version is {ver_str}"
        )

    # Incremental tables on Redshift, Databricks and Fabric Warehouse before 0.7.0
    if command == "workflow" and not capabilities.keeps_every_increment:
        target = str(params.get("publish_target", "")).lower()
        for target_id, label in _LAST_RUN_ONLY_TARGETS.items():
            if target_id in target and target_id in capabilities.publish_targets:
                ver_str = str(detected_version) if detected_version else "unknown"
                warnings.append(
                    f"{label}: before LakeXpress 0.7.0 (detected version is "
                    f"{ver_str}) an incremental table holds only the rows of its "
                    f"last run. Upgrade before publishing incremental tables there"
                )

    # Lz4Raw compression requires LakeXpress 0.6.16+
    if (
        params.get("compression_type") == "Lz4Raw"
        and "Lz4Raw" not in capabilities.compression_types
    ):
        ver_str = str(detected_version) if detected_version else "unknown"
        warnings.append(
            f"--compression_type Lz4Raw requires LakeXpress 0.6.16+, "
            f"but detected version is {ver_str}: use Zstd or Snappy, or "
            f"upgrade"
        )

    # -p 0 and negative degrees are sized from the cores in 0.6.16+ only
    fastbcp_p = params.get("fastbcp_p")
    if (
        command == "config_create"
        and isinstance(fastbcp_p, int)
        and fastbcp_p < 1
        and not capabilities.supports_auto_parallel_degree
    ):
        ver_str = str(detected_version) if detected_version else "unknown"
        warnings.append(
            f"--fastbcp_p {fastbcp_p} asks FastBCP to size the export from the "
            f"cores of the machine, which requires LakeXpress 0.6.16+; "
            f"detected version is {ver_str}, which exports every table on one "
            f"stream for any value below 2: give a fixed degree (2 or more) or "
            f"upgrade"
        )

    # DataDriven / Timepartition exports fail in 0.6.11 to 0.6.14
    if command == "config_create" and capabilities.partitioned_export_broken:
        methods = _table_config_methods(str(params.get("fastbcp_table_config") or ""))
        used = sorted({m for m in methods if m in _PARTITIONED_METHODS})
        if used:
            ver_str = str(detected_version) if detected_version else "unknown"
            names = " and ".join(
                {"datadriven": "DataDriven", "timepartition": "Timepartition"}[m]
                for m in used
            )
            warnings.append(
                f"LakeXpress {ver_str} fails the {names} exports of "
                f"--fastbcp_table_config after FastBCP wrote their files ('The "
                f"files written for ... are in N folders', exit code 41): this "
                f"affects 0.6.11 to 0.6.14 and is fixed in 0.6.15. Upgrade, or "
                f"use another method for these tables"
            )

    # Physical in --fastbcp_table_config: stored as FastBCP prints it before 0.6.14
    if (
        command == "config_create"
        and not capabilities.supports_physical_in_table_config
        and "physical"
        in _table_config_methods(str(params.get("fastbcp_table_config") or ""))
    ):
        ver_str = str(detected_version) if detected_version else "unknown"
        warnings.append(
            f"Physical in --fastbcp_table_config needs LakeXpress 0.6.14+; "
            f"detected version is {ver_str}, which stores the method FastBCP "
            f"prints ('Physical (Ctid)') on the job, and a re-run of the job "
            f"(resume) passes it back, which FastBCP refuses. Use Ctid "
            f"(PostgreSQL), Physloc (SQL Server) or Rowid (Oracle) instead"
        )

    # db2 and netezza sources require LakeXpress 0.6.14+
    source_db_type = str(params.get("source_db_type", "")).lower()
    for source_id, label in (("db2", "IBM Db2 for LUW"), ("netezza", "IBM Netezza")):
        if source_id in source_db_type and source_id not in capabilities.source_databases:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"{label} source (\"ds_type\": \"{source_id}\") requires "
                f"LakeXpress 0.6.14+, but detected version is {ver_str}"
            )

    # teradata source requires LakeXpress 0.4.0+
    if "teradata" in str(params.get("source_db_type", "")).lower():
        if "teradata" not in capabilities.source_databases:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"Teradata source requires LakeXpress 0.4.0+, "
                f"but detected version is {ver_str}"
            )

    # redshift publish target requires LakeXpress 0.4.0+
    if "redshift" in str(params.get("publish_target", "")).lower():
        if "redshift" not in capabilities.publish_targets:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"Redshift publish target requires LakeXpress 0.4.0+, "
                f"but detected version is {ver_str}"
            )

    # LakeXpress 0.4.0+ removed the local sync registry, so -a / --lxdb_auth_id /
    # --sync_id are mandatory on every sync, sync_export, sync_publish call.
    if command in ("sync", "sync_export", "sync_publish") and not capabilities.supports_sync_registry:
        missing: list[str] = []
        if not params.get("sync_id"):
            missing.append("--sync_id")
        if not params.get("log_db_auth_id"):
            missing.append("--lxdb_auth_id")
        if not params.get("auth_file"):
            missing.append("-a (auth_file)")
        if missing:
            ver_str = str(detected_version) if detected_version else "unknown"
            warnings.append(
                f"LakeXpress {ver_str} requires {', '.join(missing)} on every "
                f"{command} call -- the local sync registry "
                f"(~/.lakexpress/syncs.json) was removed in 0.4.0."
            )

    return warnings
