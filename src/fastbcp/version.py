"""
Version capabilities registry for FastBCP.

This module contains the version registry mapping FastBCP versions
to their known capabilities, plus a compatibility check function.
"""

from dataclasses import dataclass, replace
from typing import Dict, FrozenSet, Optional

from src.base.backup_asof import asof_point
from src.base.secret_references import is_secret_reference, secret_references

from .validators import (
    BACKUP_TYPES,
    DBPARTITION_FALLBACK_SOURCES,
    backup_events_table,
    backup_database_entries,
    backup_driver_option,
    backup_driver_option_text,
    has_backup_paths,
    has_log_events_where,
    names_log_backups,
)


@dataclass(frozen=True)
class VersionCapabilities:
    """Capabilities available in a specific FastBCP version."""

    source_types: FrozenSet[str]
    output_formats: FrozenSet[str]
    parallelism_methods: FrozenSet[str]
    storage_targets: FrozenSet[str]
    supports_nobanner: bool = False
    supports_version_flag: bool = False
    supports_cloud_profile: bool = False
    supports_merge: bool = False
    supports_config_file: bool = False
    # backup_mssql reads encrypted / TDE backups with the certificate's private
    # key given in --sourceuser / --sourcepassword (1.6.6+)
    supports_backup_encryption: bool = False
    # backup_rman --database takes paths and the ** pattern (1.6.8+)
    supports_backup_rman_paths: bool = False
    # backup_mssql reads the changes of a table from log backups:
    # adbc.arpemsbackup.read_mode in --sourceconnectstring (1.7.3+)
    supports_backup_mssql_changes: bool = False
    # backup_mssql applies the log: adbc.arpemsbackup.restore_log=true in
    # --sourceconnectstring (1.7.4+)
    supports_backup_mssql_restore_log: bool = False
    # backup_mssql applies the log backups (.trn) named in --database, reads
    # FASTBCP_APPLY_SOURCEDB_LOGS, and its --database takes paths and ** (1.7.5+)
    supports_backup_mssql_log_backups: bool = False
    # backup_mssql at a point in time: ASOF(ts:|lsn:) at the end of the query,
    # lsn: / ts: in FASTBCP_BACKUP_RESTORE_POINT (1.8.1+)
    supports_backup_mssql_point_in_time: bool = False
    # {secret:<store>:<path>} in place of a password (1.8.1+)
    supports_secret_references: bool = False
    # FASTBCP_SOURCE_STRICT_SECURITY and tls_profile on the adbc_* types (1.8.1+)
    supports_tls_profiles: bool = False
    # --merge true stops the run for .parquet, .json and .xlsx outputs (1.8.1+)
    refuses_merge_parquet_json_xlsx: bool = False
    # Random and RangeId send the rows with a NULL key to the first chunk, and
    # Random keeps the rows with a negative key; both were lost before (1.9.0+)
    parallel_keys_keep_null_rows: bool = False
    # Random on SAP HANA and Ntile on MySQL work; they failed before (1.9.0+)
    supports_random_hana_ntile_mysql: bool = False
    # odbc on an Informix server: Informix dialect for the query and the parallel
    # methods, Patch2=15 with IBM's Db2 ODBC/CLI driver (1.9.0+)
    supports_odbc_informix: bool = False
    # backup_mssql log events: a WHERE on arpemsbackup.log_events applied in the
    # driver, arpemsbackup.log_events_summary, the events read with .trn files
    # (ArpeMSBackup 0.11+, FastBCP 1.9.0+)
    supports_backup_mssql_log_events_filter: bool = False


# First FastBCP release accepting each ADBC connection type
ADBC_MIN_VERSIONS: Dict[str, str] = {
    "adbc_mssql": "1.0.0.0",
    "adbc_pgsql": "1.1.0.0",
    "adbc_oracle": "1.2.0.0",
    "adbc_netezza": "1.3.0.0",
    "adbc_teradata": "1.4.0.0",
    "adbc_db2": "1.7.0.0",
    "adbc_informix": "1.9.0.0",
}

# First FastBCP release accepting each backup connection type
BACKUP_MIN_VERSIONS: Dict[str, str] = {
    "backup_mssql": "1.5.0.0",
    "backup_rman": "1.6.0.0",
}

# Every connection type added after 0.29, with the first release accepting it
SOURCE_TYPE_MIN_VERSIONS: Dict[str, str] = {**ADBC_MIN_VERSIONS, **BACKUP_MIN_VERSIONS}

# Engine-specific methods replaced by Physical in FastBCP 1.4 (removed in 2.0)
DEPRECATED_PHYSICAL_METHODS = frozenset(["Ctid", "Rowid", "Physloc", "NZDataSlice"])


# Static version registry: version string -> capabilities
VERSION_REGISTRY: Dict[str, VersionCapabilities] = {
    "0.29.1.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
    ),
    "0.30.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "0.31.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "0.32.4.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "1.0.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
                "adbc_mssql",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "1.1.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
                "adbc_mssql",
                "adbc_pgsql",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "1.2.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
                "adbc_mssql",
                "adbc_pgsql",
                "adbc_oracle",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "1.3.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
                "adbc_mssql",
                "adbc_pgsql",
                "adbc_oracle",
                "adbc_netezza",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "DBPartition",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
    "1.4.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzcopy",
                "nzoledb",
                "nzsql",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
                "adbc_mssql",
                "adbc_pgsql",
                "adbc_oracle",
                "adbc_netezza",
                "adbc_teradata",
            ]
        ),
        output_formats=frozenset(
            [
                "csv",
                "tsv",
                "json",
                "bson",
                "parquet",
                "xlsx",
                "binary",
            ]
        ),
        parallelism_methods=frozenset(
            [
                "Ctid",
                "DataDriven",
                "DBPartition",
                "Ntile",
                "NZDataSlice",
                "None",
                "Physical",
                "Physloc",
                "Random",
                "RangeId",
                "Rowid",
                "Timepartition",
            ]
        ),
        storage_targets=frozenset(
            [
                "local",
                "s3",
                "s3compatible",
                "azure_blob",
                "azure_datalake",
                "fabric_onelake",
                "gcs",
            ]
        ),
        supports_nobanner=True,
        supports_version_flag=True,
        supports_cloud_profile=True,
        supports_merge=True,
        supports_config_file=True,
    ),
}


def _extends(base: VersionCapabilities, new_sources=(), **flags) -> VersionCapabilities:
    """Capabilities of a release that adds connection types or features to ``base``."""
    return replace(base, source_types=base.source_types | frozenset(new_sources), **flags)


# 1.5: SQL Server backup files (backup_mssql, ArpeMSBackup). Parquet only,
# parallel methods None and Physical (resolved to Pages).
VERSION_REGISTRY["1.5.0.0"] = _extends(VERSION_REGISTRY["1.4.0.0"], ["backup_mssql"])
# 1.6.0: Oracle RMAN backup sets (backup_rman, ArpeOraBackup), same rules.
VERSION_REGISTRY["1.6.0.0"] = _extends(VERSION_REGISTRY["1.5.0.0"], ["backup_rman"])
# 1.6.6: encrypted and TDE SQL Server backups (private key in --sourceuser).
VERSION_REGISTRY["1.6.6.0"] = _extends(
    VERSION_REGISTRY["1.6.0.0"], supports_backup_encryption=True
)
# 1.6.8: incremental RMAN backups; backup_rman --database takes paths and **.
VERSION_REGISTRY["1.6.8.0"] = _extends(
    VERSION_REGISTRY["1.6.6.0"], supports_backup_rman_paths=True
)
# 1.7: IBM Db2 (adbc_db2, ArpeDb2); enumerated values case-insensitive;
# hanaexport removed (refused by --connectiontype long before).
VERSION_REGISTRY["1.7.0.0"] = _extends(VERSION_REGISTRY["1.6.8.0"], ["adbc_db2"])
# 1.7.3: the changes of a table read from SQL Server log backups
# (adbc.arpemsbackup.read_mode = changes, net_changes or deletes).
VERSION_REGISTRY["1.7.3.0"] = _extends(
    VERSION_REGISTRY["1.7.0.0"], supports_backup_mssql_changes=True
)
# 1.7.4: the table at the end of the log (adbc.arpemsbackup.restore_log=true).
VERSION_REGISTRY["1.7.4.0"] = _extends(
    VERSION_REGISTRY["1.7.3.0"], supports_backup_mssql_restore_log=True
)
# 1.7.5: log backups (.trn) in the backup_mssql --database are applied;
# FASTBCP_APPLY_SOURCEDB_LOGS; that --database takes paths and ** as backup_rman.
VERSION_REGISTRY["1.7.5.0"] = _extends(
    VERSION_REGISTRY["1.7.4.0"], supports_backup_mssql_log_backups=True
)

# 1.8.1 (1.7.6 and 1.8.0 were release candidates only): secret references,
# backup_mssql at a point in time, TLS profiles, --merge true refused for
# Parquet, JSON and Excel. No new command-line option.
VERSION_REGISTRY["1.8.1.0"] = _extends(
    VERSION_REGISTRY["1.7.5.0"],
    supports_backup_mssql_point_in_time=True,
    supports_secret_references=True,
    supports_tls_profiles=True,
    refuses_merge_parquet_json_xlsx=True,
)

# 1.9.0 (1.8.2 was release candidates only): IBM Informix (adbc_informix,
# ArpeInformix 0.3.1; parquet only, no Physical, DBPartition falls back to None),
# odbc on an Informix server, Random / RangeId keep the rows with a NULL key,
# Random on SAP HANA and Ntile on MySQL, SAP HANA decimals, the backup_mssql log
# events with a WHERE and their summary (ArpeMSBackup 0.13.0). No new
# command-line option.
VERSION_REGISTRY["1.9.0.0"] = _extends(
    VERSION_REGISTRY["1.8.1.0"],
    ["adbc_informix"],
    parallel_keys_keep_null_rows=True,
    supports_random_hana_ntile_mysql=True,
    supports_odbc_informix=True,
    supports_backup_mssql_log_events_filter=True,
)

# Output extensions FastBCP 1.8.1+ never merges
UNMERGED_EXTENSIONS = frozenset(["parquet", "json", "xlsx"])


def check_version_compatibility(
    params: dict,
    capabilities: VersionCapabilities,
    detected_version,
) -> list[str]:
    """Check for version-gated features and return warning strings.

    Args:
        params: The parameters dict for the command
        capabilities: Resolved capabilities for the detected version
        detected_version: The detected version, or None

    Returns:
        List of warning strings (empty if all OK)
    """
    warnings: list[str] = []
    ver_str = str(detected_version) if detected_version else "unknown"

    # ADBC and backup connection types were added one per release
    source = params.get("source") or {}
    source_type = (source.get("type") or "").strip().lower()
    if (
        source_type in SOURCE_TYPE_MIN_VERSIONS
        and source_type not in capabilities.source_types
    ):
        warnings.append(
            f"Connection type '{source_type}' requires FastBCP "
            f"{SOURCE_TYPE_MIN_VERSIONS[source_type]}+, but detected version is {ver_str}"
        )
    elif source_type == "backup_mssql" and source.get("user"):
        if not capabilities.supports_backup_encryption:
            warnings.append(
                f"Encrypted SQL Server backups (private key file in --sourceuser) "
                f"require FastBCP 1.6.6.0+, but detected version is {ver_str}"
            )
    elif source_type == "backup_rman" and has_backup_paths(source.get("database")):
        if not capabilities.supports_backup_rman_paths:
            warnings.append(
                f"backup_rman --database with paths or the '**' pattern requires "
                f"FastBCP 1.6.8.0+ (incremental RMAN backups), but detected version "
                f"is {ver_str}: give file names or patterns of the --server directory"
            )
    if source_type == "backup_mssql" and source_type in capabilities.source_types:
        warnings.extend(_backup_mssql_log_warnings(source, capabilities, ver_str))
        warnings.extend(_point_in_time_warnings(source, capabilities, ver_str))
        warnings.extend(_log_events_warnings(source, capabilities, ver_str))
    elif source_type and source_type not in BACKUP_TYPES:
        point = asof_point(source.get("query"))
        if point:
            warnings.append(
                f"ASOF({point}) is read with the connection type backup_mssql only: with "
                f"'{source_type}' FastBCP leaves it in the SQL sent to the database"
            )
    warnings.extend(_secret_warnings(source, source_type, capabilities, ver_str))
    warnings.extend(_merge_warnings(params.get("output") or {}, capabilities, ver_str))

    # Enumerated values are case-insensitive since FastBCP 1.7; the MCP
    # normalizes them to the canonical spelling, so compare the same way here.
    method = _canonical_method((params.get("options") or {}).get("method"))
    if method == "DBPartition" and method not in capabilities.parallelism_methods:
        warnings.append(
            f"Parallel method 'DBPartition' requires FastBCP 1.3.0.0+, "
            f"but detected version is {ver_str}"
        )
    if method == "Physical" and method not in capabilities.parallelism_methods:
        warnings.append(
            f"Parallel method 'Physical' requires FastBCP 1.4.0.0+, "
            f"but detected version is {ver_str}. Use the engine-specific method "
            f"(Ctid, Rowid, Physloc or NZDataSlice) instead"
        )
    if method == "DBPartition" and source_type in DBPARTITION_FALLBACK_SOURCES:
        warnings.append(
            f"Parallel method 'DBPartition' is not available with '{source_type}': "
            f"FastBCP warns and falls back to method None (one stream). Use RangeId, "
            f"Ntile, Random, DataDriven or Timepartition to read it in parallel"
        )
    warnings.extend(_parallel_key_warnings(method, source_type, capabilities, ver_str))
    if (
        method in DEPRECATED_PHYSICAL_METHODS
        and "Physical" in capabilities.parallelism_methods
    ):
        warnings.append(
            f"Parallel method '{method}' is deprecated since FastBCP 1.4 and will "
            f"be removed in 2.0: use 'Physical', which resolves to the same "
            f"strategy from the connection type"
        )

    return warnings


def _parallel_key_warnings(method, source_type: str, capabilities: VersionCapabilities, ver_str: str) -> list:
    """Random / RangeId rows lost, Random on SAP HANA and Ntile on MySQL failing,
    before FastBCP 1.9.0."""
    warnings = []
    if method in ("Random", "RangeId") and not capabilities.parallel_keys_keep_null_rows:
        lost = "a NULL key" + (" or a negative key" if method == "Random" else "")
        warnings.append(
            f"FastBCP before 1.9.0 (detected version is {ver_str}) leaves out the rows with "
            f"{lost} with the {method} method, with no error: upgrade, use Ntile, or make "
            f"sure the key has no such value"
        )
    if not capabilities.supports_random_hana_ntile_mysql:
        if method == "Random" and source_type == "hana":
            warnings.append(
                f"The Random method fails on SAP HANA before FastBCP 1.9.0 (detected version "
                f"is {ver_str}): HANA has no % operator. Use Ntile, RangeId or DataDriven"
            )
        if method == "Ntile" and source_type == "mysql":
            warnings.append(
                f"The Ntile method fails on MySQL before FastBCP 1.9.0 (detected version is "
                f"{ver_str}). Use RangeId, Random or DataDriven"
            )
    return warnings


def _log_events_warnings(source: dict, capabilities: VersionCapabilities, ver_str: str) -> list:
    """The log events of backup_mssql: WHERE, summary and .trn files (1.9.0+)."""
    query = source.get("query")
    table = backup_events_table(query)
    if not table or capabilities.supports_backup_mssql_log_events_filter:
        return []
    if table == "log_events_summary":
        return [
            f"arpemsbackup.log_events_summary requires FastBCP 1.9.0.0+ (ArpeMSBackup "
            f"0.11+), but detected version is {ver_str}"
        ]
    warnings = []
    if has_log_events_where(query):
        warnings.append(
            f"A WHERE on arpemsbackup.log_events requires FastBCP 1.9.0.0+ (applied in "
            f"the driver), but detected version is {ver_str}: export the events without it"
        )
    if names_log_backups(source.get("database")):
        warnings.append(
            f"arpemsbackup.log_events with log backups (.trn) in --database requires "
            f"FastBCP 1.9.0.0+, but detected version is {ver_str}"
        )
    return warnings


def _point_in_time_warnings(source: dict, capabilities: VersionCapabilities, ver_str: str) -> list:
    """backup_mssql at a point in time (1.8.1+)."""
    connect_string = source.get("connect_string")
    point = asof_point(source.get("query"))
    restore_point = backup_driver_option_text(connect_string, "restore_point") or ""
    if not capabilities.supports_backup_mssql_point_in_time:
        if point:
            return [
                f"ASOF({point}) in the query (a table at a point in time) requires "
                f"FastBCP 1.8.1.0+, but detected version is {ver_str}: the clause is not "
                f"understood there"
            ]
        if restore_point.lower().startswith(("lsn:", "ts:")):
            return [
                f"adbc.arpemsbackup.restore_point={restore_point} (a point in time) "
                f"requires FastBCP 1.8.1.0+, but detected version is {ver_str}"
            ]
        return []
    files = backup_driver_option_text(connect_string, "file") or source.get("database")
    # a pattern such as '*' applies the .trn files it matches
    open_pattern = any(entry.endswith("*") for entry in backup_database_entries(files))
    if point and not names_log_backups(files) and not open_pattern:
        return [
            f"ASOF({point}) replays the log up to that point: give the log backups (.trn) "
            f"with the full backup, every one from it up to the point with no gap "
            f"(e.g. 'erp_full.bak;erp_log_*.trn')"
        ]
    return []


def _secret_warnings(source: dict, source_type: str, capabilities: VersionCapabilities, ver_str: str) -> list:
    """Secret references {secret:...}: FastBCP 1.8.1+; limit of the Oracle provider."""
    if is_secret_reference(source.get("password")):
        where = "password"
    elif secret_references(source.get("connect_string")):
        where = "connect_string"
    else:
        return []
    if not capabilities.supports_secret_references:
        return [
            f"Secret reference in the source {where} requires FastBCP 1.8.1.0+, but "
            f"detected version is {ver_str}, which takes '{{secret:...}}' literally as "
            f"the value: write the password, or upgrade"
        ]
    if source_type == "oraodp":
        return [
            "oraodp: a secret holding both a single and a double quote cannot be written "
            "in the Oracle provider's connection string; FastBCP stops and names the reference"
        ]
    return []


def _merge_warnings(output: dict, capabilities: VersionCapabilities, ver_str: str) -> list:
    """Outputs whose parallel files are never merged: --merge true stops the run."""
    if not output.get("merge"):
        return []
    # FastBCP reads the format from the extension of --fileoutput, before .gz
    name = str(output.get("file_output") or f"output.{output.get('format')}").strip().lower()
    if name.endswith(".gz"):
        return [
            "merge=true with a .gz output stops FastBCP 0.32.2+ (exit code 1; the merged file "
            "is invalid on older versions): set merge to false to keep one file per "
            "parallel stream"
        ]
    extension = name.rpartition(".")[2]
    if capabilities.refuses_merge_parquet_json_xlsx and extension in UNMERGED_EXTENSIONS:
        return [
            f"merge=true with a .{extension} output stops FastBCP 1.8.1+ (exit code 1, "
            f"detected version is {ver_str}): set merge to false, which writes one file per "
            f"parallel stream (a single file with method None)"
        ]
    return []


def _canonical_method(method) -> Optional[str]:
    """Return the canonical spelling of a parallel method name (case-insensitive)."""
    if not isinstance(method, str):
        return method
    for known in _ALL_METHODS:
        if known.lower() == method.strip().lower():
            return known
    return method


def _backup_mssql_log_warnings(source: dict, capabilities: VersionCapabilities, ver_str: str) -> list:
    """Log backups, paths and the log driver options of backup_mssql (1.7.3 to 1.7.5)."""
    warnings = []
    database = source.get("database")
    connect_string = source.get("connect_string")
    if names_log_backups(database) and not capabilities.supports_backup_mssql_log_backups:
        warnings.append(
            f"Log backups (.trn) in the backup_mssql --database are applied by "
            f"FastBCP 1.7.5.0+, but detected version is {ver_str}: upgrade to read "
            f"the table as it is at the end of the last log backup"
        )
    if has_backup_paths(database) and not capabilities.supports_backup_mssql_log_backups:
        warnings.append(
            f"backup_mssql --database with paths or the '**' pattern requires "
            f"FastBCP 1.7.5.0+, but detected version is {ver_str}: give file names "
            f"or patterns of the --server directory"
        )
    read_mode = backup_driver_option(connect_string, "read_mode")
    if read_mode is not None and not capabilities.supports_backup_mssql_changes:
        warnings.append(
            f"adbc.arpemsbackup.read_mode (the changes of a table, read from the log "
            f"backups) requires FastBCP 1.7.3.0+, but detected version is {ver_str}"
        )
    restore_log = backup_driver_option(connect_string, "restore_log")
    if restore_log is not None and not capabilities.supports_backup_mssql_restore_log:
        warnings.append(
            f"adbc.arpemsbackup.restore_log (the table at the end of the log) requires "
            f"FastBCP 1.7.4.0+, but detected version is {ver_str}"
        )
    return warnings


_ALL_METHODS = sorted(
    {m for caps in VERSION_REGISTRY.values() for m in caps.parallelism_methods}
)
