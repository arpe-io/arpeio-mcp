"""
Version capabilities registry for FastTransfer.

This module defines the version registry mapping FastTransfer versions
to their known capabilities (supported source/target types, parallelism
methods, and feature flags).
"""

import re
from dataclasses import dataclass, replace
from typing import Dict, FrozenSet, Optional

from ..base.version_detector import ToolVersion
from .validators import (
    is_duckdb_arrow_pair,
    asof_point,
    backup_driver_option,
    backup_log_backups_as_paths,
    backup_log_backups_given,
    changes_of,
    is_secret_reference,
    secret_references,
    secret_store,
    strip_comments,
)


@dataclass(frozen=True)
class VersionCapabilities:
    """Capabilities available in a specific FastTransfer version."""

    source_types: FrozenSet[str]
    target_types: FrozenSet[str]
    parallelism_methods: FrozenSet[str]
    supports_nobanner: bool = False
    supports_version_flag: bool = False
    supports_file_input: bool = False
    supports_settings_file: bool = False
    supports_license_path: bool = False
    # 0.18.2+: no trial mode, a licence file is always required
    requires_license: bool = False
    # 1.1+: --loadmode Create (and Replace as its alias) and --inferdatatype
    supports_create_load_mode: bool = False
    # 1.1+: host:port accepted as a SQL Server --sourceserver / --targetserver
    # by the native types (handed to the driver as host,port)
    supports_mssql_host_colon_port: bool = False
    # 1.1.4+: load mode Create from a backup source gives the target table the
    # column types declared in the backup (generic types before)
    supports_backup_declared_types: bool = False
    # 1.1.6+: backup_mssql at a point in time (ASOF(ts:|lsn:) in the query,
    # FASTTRANSFER_BACKUP_RESTORE_POINT lsn: / ts: / set: / asof:), and the log
    # backups (.trn) among the files applied (ignored before)
    supports_backup_point_in_time: bool = False
    # 1.1.6+: TLS profiles of the adbc_* ends (FASTTRANSFER_SOURCE_STRICT_SECURITY,
    # FASTTRANSFER_TARGET_STRICT_SECURITY, tls_profile in the connection string)
    supports_tls_profiles: bool = False
    # 1.2+: secret references {secret:<store>:<path>} in place of a password
    supports_secret_references: bool = False
    # 1.3+: CHANGES(...) on a backup source, and WHERE filters in its query
    supports_backup_changes: bool = False
    # 1.3+: the keyring and bao secret stores, and #Field on a keepass reference
    supports_secret_vaults: bool = False
    # 1.4+: DuckDB on one side of an adbc_* or backup type
    supports_duckdb_arrow: bool = False
    # 1.4+: remote DuckDB, quack:<host>[:<port>] as the server
    supports_duckdb_quack: bool = False
    # 1.5+: --loadmode Merge and --keycolumns
    supports_merge_load_mode: bool = False


# Parallel methods added after 0.16, with the first version that accepts them
METHOD_MIN_VERSIONS: Dict[str, str] = {
    "DBPartition": "0.18.0.0",
    "Timepartition": "0.18.0.0",
    "Physical": "1.0.0.0",
}

# ADBC connection types (source and target) added in FastTransfer 1.0
_ADBC_10_TYPES = frozenset(
    [
        "adbc_mssql",
        "adbc_pgsql",
        "adbc_oracle",
        "adbc_netezza",
        "adbc_db2",
        "adbc_teradata",
    ]
)
ADBC_MIN_VERSION = "1.0.0.0"
# adbc_informix (ArpeInformix) came with FastTransfer 1.3
ADBC_INFORMIX_MIN_VERSION = "1.3.0.0"
ADBC_TYPES = _ADBC_10_TYPES | {"adbc_informix"}

# Backup source types (SQL Server .bak files, Oracle RMAN backup sets), added
# in FastTransfer 1.1, with --loadmode Create and --inferdatatype
BACKUP_TYPES = frozenset(["backup_mssql", "backup_rman"])
BACKUP_MIN_VERSION = "1.1.0.0"
CREATE_MIN_VERSION = "1.1.0.0"
CREATE_LOAD_MODES = frozenset(["Create", "Replace"])

# backup_mssql: Create takes the declared types (1.1.4); point in time and log
# backups applied, TLS profiles (1.1.6); secret references (1.2)
BACKUP_DECLARED_TYPES_MIN_VERSION = "1.1.4.0"
POINT_IN_TIME_MIN_VERSION = "1.1.6.0"
TLS_PROFILE_MIN_VERSION = "1.1.6.0"
SECRETS_MIN_VERSION = "1.2.0.0"
# CHANGES(...) and WHERE on a backup query, keyring / bao stores, keepass #Field
BACKUP_CHANGES_MIN_VERSION = "1.3.0.0"
SECRET_VAULTS_MIN_VERSION = "1.3.0.0"
# DuckDB with an adbc_* or backup type, remote DuckDB (quack:)
DUCKDB_ARROW_MIN_VERSION = "1.4.0.0"
# --loadmode Merge, --keycolumns, set operations in the source query, and
# --mapmethod the same way on every target
MERGE_MIN_VERSION = "1.5.0.0"
# log backups given as paths or URLs (uri=, adbc.arpemsbackup.path) are applied
LOG_PATHS_MIN_VERSION = "1.2.4.0"

# Native connection types whose server is a SQL Server name: host:port is
# accepted from 1.1 (adbc_mssql took it from 1.0)
MSSQL_NATIVE_SERVER_TYPES = frozenset(["mssql", "msbulk", "msoledbsql"])

# Engine-specific methods replaced by Physical in FastTransfer 1.0 (removed in 2.0)
DEPRECATED_PHYSICAL_METHODS = frozenset(["Ctid", "Rowid", "Physloc", "NZDataSlice"])
PHYSICAL_METHODS = DEPRECATED_PHYSICAL_METHODS | {"Physical"}

# host:port, host a name, an IPv4 address or a bracketed IPv6 address
_HOST_COLON_PORT = re.compile(r"^(?:\[[^\]]+\]|[^:,\\\[\]\s]+):\d{1,5}$")

# Targets whose --useworktables merge failed before 1.0: nothing was loaded
# and the run still exited 0.
WORK_TABLES_BROKEN_TARGETS = frozenset(["msbulk", "pgcopy"])


# Static version registry: version string -> capabilities
VERSION_REGISTRY: Dict[str, VersionCapabilities] = {
    "0.16.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "duckdb",
                "duckdbstream",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzoledb",
                "nzsql",
                "nzcopy",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        target_types=frozenset(
            [
                "clickhousebulk",
                "duckdb",
                "hanabulk",
                "msbulk",
                "mysqlbulk",
                "nzbulk",
                "orabulk",
                "oradirect",
                "pgcopy",
                "pgsql",
                "teradata",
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
        supports_nobanner=True,
        supports_version_flag=True,
        supports_file_input=True,
        supports_settings_file=True,
        supports_license_path=True,
    ),
    "0.17.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "duckdb",
                "duckdbstream",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzoledb",
                "nzsql",
                "nzcopy",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        target_types=frozenset(
            [
                "clickhousebulk",
                "duckdb",
                "hanabulk",
                "msbulk",
                "mysqlbulk",
                "nzbulk",
                "orabulk",
                "oradirect",
                "pgcopy",
                "pgsql",
                "teradata",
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
        supports_nobanner=True,
        supports_version_flag=True,
        supports_file_input=True,
        supports_settings_file=True,
        supports_license_path=True,
    ),
    "0.17.1.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "duckdb",
                "duckdbstream",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzoledb",
                "nzsql",
                "nzcopy",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        target_types=frozenset(
            [
                "clickhousebulk",
                "duckdb",
                "hanabulk",
                "msbulk",
                "mysqlbulk",
                "nzbulk",
                "orabulk",
                "oradirect",
                "pgcopy",
                "pgsql",
                "teradata",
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
        supports_nobanner=True,
        supports_version_flag=True,
        supports_file_input=True,
        supports_settings_file=True,
        supports_license_path=True,
    ),
    # 0.18.0: DBPartition and Timepartition parallel methods,
    # FASTTRANSFER_DATEFORMAT environment variable (Timepartition date bounds)
    "0.18.0.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "duckdb",
                "duckdbstream",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzoledb",
                "nzsql",
                "nzcopy",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        target_types=frozenset(
            [
                "clickhousebulk",
                "duckdb",
                "hanabulk",
                "msbulk",
                "mysqlbulk",
                "nzbulk",
                "orabulk",
                "oradirect",
                "pgcopy",
                "pgsql",
                "teradata",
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
        supports_nobanner=True,
        supports_version_flag=True,
        supports_file_input=True,
        supports_settings_file=True,
        supports_license_path=True,
    ),
    # 0.18.1: security/maintenance release (patched .NET dependencies, Ctid /
    # pgcopy snapshot consistency); no CLI changes
    "0.18.1.0": VersionCapabilities(
        source_types=frozenset(
            [
                "clickhouse",
                "duckdb",
                "duckdbstream",
                "hana",
                "mssql",
                "msoledbsql",
                "mysql",
                "nzoledb",
                "nzsql",
                "nzcopy",
                "odbc",
                "oledb",
                "oraodp",
                "pgcopy",
                "pgsql",
                "teradata",
            ]
        ),
        target_types=frozenset(
            [
                "clickhousebulk",
                "duckdb",
                "hanabulk",
                "msbulk",
                "mysqlbulk",
                "nzbulk",
                "orabulk",
                "oradirect",
                "pgcopy",
                "pgsql",
                "teradata",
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
        supports_nobanner=True,
        supports_version_flag=True,
        supports_file_input=True,
        supports_settings_file=True,
        supports_license_path=True,
    ),
}

# 0.18.2: licensing release. No trial mode: a licence file is always required
# (exit code 99 without one; only --help and --version run). The default
# FastTransfer.lic is looked up in the current directory, then next to the
# binary, and multi-block licence files (MigratorXpress licences) are accepted.
# No CLI change.
VERSION_REGISTRY["0.18.2.0"] = replace(
    VERSION_REGISTRY["0.18.1.0"], requires_license=True
)


# 1.0.0: ADBC connection types (adbc_*) as sources and targets, backed by the
# bundled Arpe ADBC drivers (both ends must be adbc_*; Windows x64 and Linux x64).
# Physical parallel method, resolved to Ctid / Rowid / Physloc / NZDataSlice from
# the source connection type; those four names are deprecated (removed in 2.0).
# The sets below are those of the 1.0.0 argument parser (the Netezza copy source
# is nzbulk).
VERSION_REGISTRY["1.0.0.0"] = VersionCapabilities(
    source_types=frozenset(
        [
            "clickhouse",
            "duckdb",
            "duckdbstream",
            "hana",
            "mssql",
            "msoledbsql",
            "mysql",
            "nzbulk",
            "nzoledb",
            "nzsql",
            "odbc",
            "oledb",
            "oraodp",
            "pgcopy",
            "pgsql",
            "teradata",
            *_ADBC_10_TYPES,
        ]
    ),
    target_types=frozenset(
        [
            "clickhousebulk",
            "duckdb",
            "hanabulk",
            "msbulk",
            "mysqlbulk",
            "nzbulk",
            "orabulk",
            "oradirect",
            "pgcopy",
            "pgsql",
            "teradata",
            *_ADBC_10_TYPES,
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
    supports_nobanner=True,
    supports_version_flag=True,
    supports_file_input=True,
    supports_settings_file=True,
    supports_license_path=True,
    requires_license=True,
)

# 1.1.0: --loadmode Create (creates the target table from the source when it
# does not exist, truncates it when it exists; Replace is its alias, it behaved
# like Append before) with --inferdatatype allvarchar | fast | best. Backup
# source types backup_mssql and backup_rman, to an adbc_* target, with the
# methods None and Physical (resolved to Pages). FASTTRANSFER_ADBC_SSLMODE for
# adbc_netezza / adbc_pgsql. SQL Server server names: host:port accepted, the
# tcp: prefix and host\INSTANCE:port refused before any connection. Same target
# types and parallel methods as 1.0.0.
VERSION_REGISTRY["1.1.0.0"] = replace(
    VERSION_REGISTRY["1.0.0.0"],
    source_types=VERSION_REGISTRY["1.0.0.0"].source_types | BACKUP_TYPES,
    supports_create_load_mode=True,
    supports_mssql_host_colon_port=True,
)

# 1.1.1 to 1.1.3: bundled drivers updated, no CLI change.
# 1.1.4: load mode Create from a backup source takes the column types declared
# in the backup (datetime2(7), money, nvarchar(60)...) instead of generic ones.
VERSION_REGISTRY["1.1.4.0"] = replace(
    VERSION_REGISTRY["1.1.0.0"], supports_backup_declared_types=True
)
# 1.1.5: bundled driver update. 1.1.6: backup_mssql reads a table at a point in
# time (ASOF(ts:...) / ASOF(lsn:...) at the end of the query;
# FASTTRANSFER_BACKUP_RESTORE_POINT takes lsn:, ts:, set: and asof:), and applies
# the log backups (.trn) among the files (they were ignored, without a word);
# TLS profiles of the adbc_* ends (FASTTRANSFER_SOURCE_STRICT_SECURITY,
# FASTTRANSFER_TARGET_STRICT_SECURITY).
VERSION_REGISTRY["1.1.6.0"] = replace(
    VERSION_REGISTRY["1.1.4.0"],
    supports_backup_point_in_time=True,
    supports_tls_profiles=True,
)
# 1.2.0: secret references {secret:<store>:<path>} in the password options and
# connection strings (stores env, wincred, keepass, file; FASTTRANSFER_SECRETS_*
# variables and the Secrets section of the settings file). Same connection
# types, parallel methods and load modes as 1.1.
VERSION_REGISTRY["1.2.0.0"] = replace(
    VERSION_REGISTRY["1.1.6.0"], supports_secret_references=True
)
# 1.2.1 to 1.2.4: bundled drivers updated, no CLI change. From backup_mssql:
# the log events views and the log backups of a TDE database taken WITH
# COMPRESSION (1.2.2), several certificate keys (1.2.3), log backups given as
# paths or URLs applied (1.2.4; ignored before).
# 1.3.0: adbc_informix source and target (ADBC on both ends; no DBPartition,
# Physical or trusted authentication). Backup sources: CHANGES(...) and WHERE
# filters in the query, uncompressed TDE log backups read. Secret stores
# keyring and bao (OpenBao / HashiCorp Vault), #Field on a keepass reference.
VERSION_REGISTRY["1.3.0.0"] = replace(
    VERSION_REGISTRY["1.2.0.0"],
    source_types=VERSION_REGISTRY["1.2.0.0"].source_types | {"adbc_informix"},
    target_types=VERSION_REGISTRY["1.2.0.0"].target_types | {"adbc_informix"},
    supports_backup_changes=True,
    supports_secret_vaults=True,
)
# 1.4.0: DuckDB 2.0. adbc_* and backup sources load duckdb, duckdb and
# duckdbstream load the adbc_* targets; quack:<host>[:<port>] as the server of a
# DuckDB type; FASTTRANSFER_DUCKDB_STORAGE_VERSION. No new command-line option.
VERSION_REGISTRY["1.4.0.0"] = replace(
    VERSION_REGISTRY["1.3.0.0"], supports_duckdb_arrow=True, supports_duckdb_quack=True
)

# 1.5.0: --loadmode Merge with --keycolumns, the deletes of CHANGES(..., MODE:net)
# applied to the target, UNION / WITH in the source query, --mapmethod the same way
# on every target
VERSION_REGISTRY["1.5.0.0"] = replace(
    VERSION_REGISTRY["1.4.0.0"], supports_merge_load_mode=True
)


def check_version_compatibility(
    params: dict,
    capabilities: VersionCapabilities,
    detected_version: Optional[ToolVersion],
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

    source = params.get("source") or {}
    target = params.get("target") or {}
    options = params.get("options") or {}
    source_type = (source.get("type") or "").strip().lower()
    target_type = (target.get("type") or "").strip().lower()
    physical_supported = "Physical" in capabilities.parallelism_methods

    # ADBC connection types (FastTransfer 1.0+)
    for side, conn_type, known in (
        ("source", source_type, capabilities.source_types),
        ("target", target_type, capabilities.target_types),
    ):
        if conn_type in ADBC_TYPES and conn_type not in known:
            minimum = ADBC_INFORMIX_MIN_VERSION if conn_type == "adbc_informix" else ADBC_MIN_VERSION
            warnings.append(
                f"Connection type '{conn_type}' ({side}) requires FastTransfer "
                f"{minimum}+, but detected version is {ver_str}"
            )

    # Backup source types (FastTransfer 1.1+)
    if source_type in BACKUP_TYPES and source_type not in capabilities.source_types:
        warnings.append(
            f"Connection type '{source_type}' (source) requires FastTransfer "
            f"{BACKUP_MIN_VERSION}+, but detected version is {ver_str}"
        )

    # DuckDB with an adbc_* or backup type, remote DuckDB (FastTransfer 1.4+)
    if not capabilities.supports_duckdb_arrow and is_duckdb_arrow_pair(source_type, target_type):
        warnings.append(
            f"'{source_type}' to '{target_type}' requires FastTransfer "
            f"{DUCKDB_ARROW_MIN_VERSION}+, but detected version is {ver_str}: before, "
            f"the adbc_* and backup types do not go with DuckDB"
        )
    if not capabilities.supports_duckdb_quack:
        for side, conn, conn_type in (("source", source, source_type), ("target", target, target_type)):
            if conn_type in ("duckdb", "duckdbstream") and str(
                conn.get("server") or ""
            ).strip().lower().startswith("quack:"):
                warnings.append(
                    f"A remote DuckDB (quack:, {side}) requires FastTransfer "
                    f"{DUCKDB_ARROW_MIN_VERSION}+, but detected version is {ver_str}"
                )

    # --loadmode Merge, --mapmethod Name and set operations (FastTransfer 1.5+)
    warnings.extend(_merge_warnings(source, target, options, capabilities, ver_str))

    # --loadmode Create and --inferdatatype (FastTransfer 1.1+)
    load_mode = options.get("load_mode")
    infer = options.get("infer_data_type")
    creates = load_mode in CREATE_LOAD_MODES
    if not capabilities.supports_create_load_mode:
        if load_mode == "Create":
            warnings.append(
                f"Load mode 'Create' requires FastTransfer {CREATE_MIN_VERSION}+, but "
                f"detected version is {ver_str}: create the target table first and "
                f"use 'Truncate' or 'Append'"
            )
        elif load_mode == "Replace":
            warnings.append(
                f"Load mode 'Replace' behaves like 'Append' before FastTransfer "
                f"{CREATE_MIN_VERSION} (detected version is {ver_str}): the target "
                f"table is neither created nor truncated"
            )
        if infer:
            warnings.append(
                f"infer_data_type (--inferdatatype) requires FastTransfer "
                f"{CREATE_MIN_VERSION}+, but detected version is {ver_str}"
            )
    elif infer and not creates:
        warnings.append(
            f"infer_data_type '{infer}' is only used with load mode 'Create': "
            f"FastTransfer ignores it, with a warning, with load mode "
            f"'{load_mode or 'Append'}'"
        )
    elif creates and infer == "allvarchar" and source_type in ("odbc", "oledb"):
        warnings.append(
            f"infer_data_type 'allvarchar' needs a source whose engine is known, "
            f"not a generic {source_type} source: when the target table has to be "
            f"created, use 'fast' or a native connection type"
        )
    elif (
        creates
        and infer in ("allvarchar", "best")
        and source.get("query")
        and options.get("method") in PHYSICAL_METHODS
    ):
        warnings.append(
            f"infer_data_type '{infer}' rewrites the source query, which FastTransfer "
            f"can refuse for a query read with the Physical method (it must be a "
            f"single SELECT listing its columns): give the source schema and table "
            f"without a query, or use 'fast'"
        )

    warnings.extend(_backup_mssql_warnings(source, options, capabilities, ver_str))
    warnings.extend(_backup_query_warnings(source, capabilities, detected_version))
    warnings.extend(_secret_warnings(source, target, capabilities, ver_str))

    # SQL Server host:port: before 1.1 the native types took it for a host name
    # and failed after the connect timeout (adbc_mssql accepts it from 1.0)
    if not capabilities.supports_mssql_host_colon_port:
        for side, conn, conn_type in (
            ("source", source, source_type),
            ("target", target, target_type),
        ):
            server = (conn.get("server") or "").strip()
            sql_server = conn_type in MSSQL_NATIVE_SERVER_TYPES or (
                conn_type == "oledb"
                and (conn.get("provider") or "").strip().upper().startswith(
                    ("MSOLEDBSQL", "SQLOLEDB", "SQLNCLI")
                )
            )
            if sql_server and not conn.get("connect_string") and _HOST_COLON_PORT.match(server):
                warnings.append(
                    f"SQL Server {side} server '{server}' ({conn_type}): the "
                    f"host:port form requires FastTransfer 1.1.0.0+, but detected "
                    f"version is {ver_str}, which takes it for a host name and fails "
                    f"after the connect timeout. Write it 'host,port'"
                )

    # Parallel methods added in FastTransfer 0.18 and 1.0
    method = options.get("method")
    if method in METHOD_MIN_VERSIONS and method not in capabilities.parallelism_methods:
        hint = (
            ". Use the engine-specific method (Ctid, Rowid, Physloc or NZDataSlice) instead"
            if method == "Physical"
            else ""
        )
        warnings.append(
            f"Parallel method '{method}' requires FastTransfer "
            f"{METHOD_MIN_VERSIONS[method]}+, but detected version is {ver_str}{hint}"
        )

    if method in DEPRECATED_PHYSICAL_METHODS:
        if physical_supported and source_type == "odbc":
            # Physical refuses odbc (the engine behind the driver is unknown):
            # the deprecated Physloc is the only physical split there.
            pass
        elif physical_supported:
            warnings.append(
                f"Parallel method '{method}' is deprecated since FastTransfer 1.0 and "
                f"will be removed in 2.0: use 'Physical', which resolves to the same "
                f"strategy from the source connection type"
            )
        elif method == "NZDataSlice" and source_type in ("nzbulk", "nzoledb"):
            warnings.append(
                f"Parallel method 'NZDataSlice' with a {source_type} source requires "
                f"FastTransfer 1.0.0.0+, but detected version is {ver_str}: "
                f"use the nzsql connection type"
            )
        elif (
            method == "NZDataSlice"
            and source_type
            and not (source.get("schema") and source.get("table"))
        ):
            warnings.append(
                f"Parallel method 'NZDataSlice' requires the source schema and table "
                f"before FastTransfer 1.0.0.0, and detected version is {ver_str}"
            )
        elif method == "Physloc" and source_type == "msoledbsql":
            warnings.append(
                f"Parallel method 'Physloc' with a msoledbsql source requires "
                f"FastTransfer 1.0.0.0+, but detected version is {ver_str}: "
                f"use the mssql connection type"
            )

    # --useworktables: before 1.0 the merge into an msbulk / pgcopy target
    # failed, the error was only logged and the run exited 0 with an empty target
    if (
        options.get("use_work_tables")
        and target_type in WORK_TABLES_BROKEN_TARGETS
        and not physical_supported
    ):
        warnings.append(
            f"use_work_tables with a {target_type} target loses the data on "
            f"FastTransfer older than 1.0.0.0 (detected version is {ver_str}): the "
            f"merge fails, nothing is loaded and the exit code is still 0. Remove "
            f"use_work_tables or upgrade to 1.0.0+"
        )

    return warnings


def _merge_warnings(
    source: dict, target: dict, options: dict, capabilities: VersionCapabilities, ver_str: str
) -> list:
    """Load mode Merge, and what 1.5 changed in --mapmethod."""
    warnings: list[str] = []
    source_type = (source.get("type") or "").strip().lower()
    target_type = (target.get("type") or "").strip().lower()
    merges = options.get("load_mode") == "Merge"
    if merges and not capabilities.supports_merge_load_mode:
        warnings.append(
            f"Load mode 'Merge' requires FastTransfer {MERGE_MIN_VERSION}+, but detected "
            f"version is {ver_str}: load a staging table, then merge it in SQL, or upgrade"
        )
    elif options.get("key_columns") and not merges:
        warnings.append(
            f"key_columns is only used with load mode 'Merge': FastTransfer ignores it, with a "
            f"warning, with load mode '{options.get('load_mode') or 'Append'}'"
        )
    elif merges and options.get("use_work_tables"):
        warnings.append(
            "use_work_tables is not used with load mode 'Merge', which has a staging table of its own"
        )
    if (
        options.get("map_method") == "Name"
        and not capabilities.supports_merge_load_mode
        and (target_type == "pgsql" or (source_type == "pgcopy" and target_type == "pgcopy"))
    ):
        warnings.append(
            f"map_method 'Name' from {source_type} to {target_type} can load values into the "
            f"wrong columns, without an error, before FastTransfer {MERGE_MIN_VERSION} (detected "
            f"version is {ver_str}): list the source columns in the order of the target, or upgrade"
        )
    return warnings


def _backup_mssql_warnings(source: dict, options: dict, capabilities: VersionCapabilities, ver_str: str) -> list:
    """backup_mssql: log backups, point in time and Create (1.1.4 to 1.1.6)."""
    warnings: list[str] = []
    if (source.get("type") or "").strip().lower() != "backup_mssql":
        return warnings
    if not capabilities.supports_create_load_mode:
        return warnings  # the backup source itself is already reported
    query = source.get("query")
    point = asof_point(query)
    logs = backup_log_backups_given(source)
    restore_point = backup_driver_option(source.get("connect_string"), "restore_point") or ""
    if not capabilities.supports_backup_point_in_time:
        if point:
            warnings.append(
                f"ASOF({point}) in the query (a table at a point in time) requires "
                f"FastTransfer {POINT_IN_TIME_MIN_VERSION}+, but detected version is "
                f"{ver_str}: the clause is not understood there"
            )
        if logs:
            warnings.append(
                f"Log backups (.trn) among the backup_mssql files are applied by FastTransfer "
                f"{POINT_IN_TIME_MIN_VERSION}+; detected version {ver_str} ignores them without "
                f"a word and reads the table as in the full and differential backups"
            )
        if restore_point.lower().startswith(("lsn:", "ts:")):
            warnings.append(
                f"adbc.arpemsbackup.restore_point={restore_point} (a point in time) needs the "
                f"ArpeMSBackup driver bundled from FastTransfer {POINT_IN_TIME_MIN_VERSION}, but "
                f"detected version is {ver_str}"
            )
    elif point and not logs:
        warnings.append(
            f"ASOF({point}) replays the log up to that point: give the log backups (.trn) "
            f"with the full backup, every one from it up to the point with no gap "
            f"(e.g. 'erp_full.bak;erp_log_*.trn')"
        )
    if (
        not capabilities.supports_backup_declared_types
        and options.get("load_mode") in CREATE_LOAD_MODES
    ):
        warnings.append(
            f"Load mode '{options.get('load_mode')}' from a backup_mssql source creates the "
            f"target table with generic column types before FastTransfer "
            f"{BACKUP_DECLARED_TYPES_MIN_VERSION} (detected version is {ver_str}; a SQL Server "
            f"target can fail on a datetime column): create the table first, or upgrade"
        )
    return warnings


def _backup_query_warnings(
    source: dict, capabilities: VersionCapabilities, detected_version: Optional[ToolVersion]
) -> list:
    """CHANGES(...) and WHERE in the query of a backup source (1.3), and log
    backups given as paths or URLs (1.2.4)."""
    warnings: list[str] = []
    source_type = (source.get("type") or "").strip().lower()
    if source_type not in BACKUP_TYPES or not capabilities.supports_create_load_mode:
        return warnings
    ver_str = str(detected_version) if detected_version else "unknown"
    query = source.get("query")
    changes = changes_of(query, source_type)
    live = strip_comments(query) if isinstance(query, str) else ""
    where = re.search(r"\bWHERE\b(?!\s+1\s*=\s*0)", live, re.IGNORECASE)
    if changes and not capabilities.supports_backup_changes:
        warnings.append(
            f"CHANGES(...) in the query (the changes of a table) requires FastTransfer "
            f"{BACKUP_CHANGES_MIN_VERSION}+, but detected version is {ver_str}: the clause "
            f"is not understood there"
        )
    elif changes and source_type == "backup_mssql" and not backup_log_backups_given(source):
        warnings.append(
            "CHANGES(...) reads the changes in the log: give the log backups (.trn) with "
            "the full backup (e.g. 'erp_full.bak;erp_log_*.trn')"
        )
    elif where and not changes and not re.search(r"\barpemsbackup\b", live, re.IGNORECASE):
        warnings.append(
            "WHERE on a backup source filters only what the driver can without a SQL "
            "engine (the technical columns of CHANGES(...), such as __action, and the "
            "views of log events), not the columns of a table"
        )
    if (
        source_type == "backup_mssql"
        and detected_version is not None
        and detected_version < ToolVersion.parse(LOG_PATHS_MIN_VERSION)
        and backup_log_backups_as_paths(source)
    ):
        warnings.append(
            f"Log backups given as paths or URLs (uri=, adbc.arpemsbackup.path) are applied "
            f"from FastTransfer {LOG_PATHS_MIN_VERSION}; detected version {ver_str} ignores "
            f"them and reads the table as in the full backup"
        )
    return warnings


def _secret_warnings(source: dict, target: dict, capabilities: VersionCapabilities, ver_str: str) -> list:
    """Secret references {secret:...}: FastTransfer 1.2+; Oracle native types."""
    warnings: list[str] = []
    for side, conn in (("source", source), ("target", target)):
        conn_type = (conn.get("type") or "").strip().lower()
        if is_secret_reference(conn.get("user")):
            warnings.append(
                f"--{side}user takes no secret reference: write the user name, or put the "
                f"reference in the {side} connect_string, as the whole value of a key"
            )
        password = conn.get("password")
        in_password = is_secret_reference(password) and not conn.get("connect_string")
        in_connect = secret_references(conn.get("connect_string"))
        if not (in_password or in_connect):
            continue
        where = "password" if in_password else "connect_string"
        references = [password] if in_password else in_connect
        newer = [
            ref for ref in references
            if secret_store(ref) in ("keyring", "bao")
            or (secret_store(ref) == "keepass" and "#" in ref)
        ]
        if not capabilities.supports_secret_references:
            warnings.append(
                f"Secret reference in the {side} {where} requires FastTransfer "
                f"{SECRETS_MIN_VERSION}+, but detected version is {ver_str}, which takes "
                f"'{{secret:...}}' literally as the value: write the password, or upgrade"
            )
        elif newer and not capabilities.supports_secret_vaults:
            warnings.append(
                f"{', '.join(newer)} ({side} {where}): the keyring and bao stores and "
                f"'#Field' of a keepass reference require FastTransfer "
                f"{SECRET_VAULTS_MIN_VERSION}+, but detected version is {ver_str}"
            )
        elif conn_type in ("oraodp", "orabulk", "oradirect"):
            warnings.append(
                f"{side} {conn_type}: a secret holding both a single and a double quote "
                f"cannot be written in the Oracle provider's connection string; "
                f"FastTransfer stops and names the reference"
            )
    return warnings
