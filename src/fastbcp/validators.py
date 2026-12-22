"""
Input validation for FastBCP MCP Server.

This module provides Pydantic models and enums for validating
all FastBCP parameters and ensuring parameter compatibility.
"""

import re
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, field_validator, model_validator

from src.base.backup_asof import extract_asof
from src.base.secret_references import is_secret_reference


class CaseInsensitiveEnum(str, Enum):
    """Enum whose values are matched case-insensitively.

    FastBCP 1.7 accepts the values of --connectiontype, --parallelmethod,
    --parquetcompression, --boolformat, --loglevel and --applicationintent in
    any case and uses the canonical spelling. The MCP does the same, and always
    emits the canonical spelling (which older FastBCP versions require).
    """

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str):
            wanted = value.strip().lower()
            for member in cls:
                if member.value.lower() == wanted:
                    return member
        return None


class SourceConnectionType(CaseInsensitiveEnum):
    """Source database connection types supported by FastBCP."""

    CLICKHOUSE = "clickhouse"
    HANA = "hana"
    MSSQL = "mssql"
    MSOLEDBSQL = "msoledbsql"
    MYSQL = "mysql"
    NETEZZA_COPY = "nzcopy"
    NETEZZA_OLEDB = "nzoledb"
    NETEZZA_SQL = "nzsql"
    ODBC = "odbc"
    OLEDB = "oledb"
    ORACLE_ODP = "oraodp"
    POSTGRES_COPY = "pgcopy"
    POSTGRES = "pgsql"
    TERADATA = "teradata"
    # ADBC connection types (FastBCP 1.0+): same sources as their native
    # counterparts, extracted through the Arpe ADBC drivers. Parquet output only.
    ADBC_MSSQL = "adbc_mssql"  # 1.0+, ArpeMSSQL
    ADBC_PGSQL = "adbc_pgsql"  # 1.1+, ArpePGSQL
    ADBC_ORACLE = "adbc_oracle"  # 1.2+, ArpeOracle
    ADBC_NETEZZA = "adbc_netezza"  # 1.3+, ArpeNetezza
    ADBC_TERADATA = "adbc_teradata"  # 1.4+, ArpeTeradata
    ADBC_DB2 = "adbc_db2"  # 1.7+, ArpeDb2 (no native counterpart)
    ADBC_INFORMIX = "adbc_informix"  # 1.9+, ArpeInformix (no native counterpart)
    # Backup files read without restoring them (embedded ADBC drivers).
    # Parquet output only, parallel methods None and Physical (Pages).
    BACKUP_MSSQL = "backup_mssql"  # 1.5+, SQL Server .bak files (ArpeMSBackup)
    BACKUP_RMAN = "backup_rman"  # 1.6+, Oracle RMAN backup sets (ArpeOraBackup)


# Each ADBC connection type with a native counterpart maps to the native type
# FastBCP rewrites it to internally, so parallelism planning follows the
# native source.
ADBC_NATIVE_TYPES = {
    "adbc_mssql": "mssql",
    "adbc_pgsql": "pgsql",
    "adbc_oracle": "oraodp",
    "adbc_netezza": "nzsql",
    "adbc_teradata": "teradata",
}

# Every ADBC connection type, including those without a native counterpart
ADBC_TYPES = frozenset([*ADBC_NATIVE_TYPES, "adbc_db2", "adbc_informix"])

# Backup connection types: --server is the directory of the backup files and
# --database names the files (names or patterns separated by ';').
BACKUP_TYPES = frozenset(["backup_mssql", "backup_rman"])

# Connection types that only write Parquet
PARQUET_ONLY_TYPES = ADBC_TYPES | BACKUP_TYPES

# ADBC types that refuse trusted authentication (-A): FastBCP stops with
# "-C <type> does not support trusted (-A) authentication: give -U and -X".
NO_TRUSTED_AUTH_TYPES = frozenset(["adbc_teradata", "adbc_db2", "adbc_informix"])

# ADBC types that need the database name in -I / --sourcedatabase
DATABASE_REQUIRED_TYPES = frozenset(["adbc_db2", "adbc_informix"])

# Parallel methods accepted by the backup connection types; FastBCP stops on
# any other with "<method> method is not available with connection type ...".
BACKUP_METHODS = ("None", "Physical")

# Native connection types per Physical strategy (FastBCP 1.4+). Physical is
# resolved from the connection type; other sources are rejected by FastBCP.
PHYSICAL_STRATEGIES = {
    "pgsql": "Ctid",
    "pgcopy": "Ctid",
    "oraodp": "Rowid",
    "mssql": "Physloc",
    "msoledbsql": "Physloc",
    "nzsql": "NZDataSlice",
    "nzcopy": "NZDataSlice",
    "nzoledb": "NZDataSlice",
    "backup_mssql": "Pages",  # 1.5+
    "backup_rman": "Pages",  # 1.6+
}

# Sources whose native table partitions DBPartition reads (FastBCP 1.3+;
# adbc_db2: Db2 for LUW range partitioning, 1.7+). ADBC types follow their
# native counterpart.
DBPARTITION_SOURCES = frozenset(
    ["mssql", "msoledbsql", "pgsql", "pgcopy", "oraodp", "mysql", "teradata", "adbc_db2"]
)

# Sources where FastBCP accepts DBPartition but reads no partitions: it warns and
# falls back to method None (adbc_informix, 1.9+).
DBPARTITION_FALLBACK_SOURCES = frozenset(["adbc_informix"])

# --query accepted by the backup connection types (no WHERE, JOIN or other
# clause): SELECT * | col1, col2, ... FROM [schema.]table for backup_mssql,
# FROM [[container.]owner.]table for backup_rman.
_IDENT = r'(?:\[[^\]]+\]|"[^"]+"|[A-Za-z_][\w$#@]*)'


def _backup_query_re(max_qualifiers: int) -> "re.Pattern[str]":
    return re.compile(
        rf"^\s*SELECT\s+(?:\*|{_IDENT}(?:\s*,\s*{_IDENT})*)\s+FROM\s+"
        rf"{_IDENT}(?:\s*\.\s*{_IDENT}){{0,{max_qualifiers}}}\s*;?\s*$",
        re.IGNORECASE | re.DOTALL,
    )


# The log events of backup_mssql, read through the driver's virtual tables
# (arpemsbackup.log_events, and from FastBCP 1.9.0 / ArpeMSBackup 0.11+
# arpemsbackup.log_events_summary). From 1.9.0, log_events also takes a WHERE
# applied in the driver: the only backup query with a WHERE.
_EVENTS_TABLE_RE = re.compile(
    r"\bFROM\s+arpemsbackup\s*\.\s*(log_events_summary|log_events)\b", re.IGNORECASE
)
_EVENT_LITERAL = r"(?:'[^']*'|-?\d+)"
_EVENT_CONDITION = (
    rf"(?:commit_time\s*(?:>=|<=|=|>|<)\s*{_EVENT_LITERAL}"
    rf"|commit_time\s+BETWEEN\s+{_EVENT_LITERAL}\s+AND\s+{_EVENT_LITERAL}"
    rf"|(?:action|schema_name|table_name|object_id)\s*"
    rf"(?:=\s*{_EVENT_LITERAL}|IN\s*\(\s*{_EVENT_LITERAL}(?:\s*,\s*{_EVENT_LITERAL})*\s*\)))"
)
LOG_EVENTS_WHERE_FORM = (
    "SELECT * | col1, col2, ... FROM arpemsbackup.log_events WHERE <condition> [AND <condition> ...], "
    "a condition being commit_time =, >, >=, <, <= '<time>', commit_time BETWEEN 'a' AND 'b', or "
    "action, schema_name, table_name, object_id = <value> or IN (<values>)"
)
_LOG_EVENTS_WHERE_RE = re.compile(
    rf"^\s*SELECT\s+(?:\*|{_IDENT}(?:\s*,\s*{_IDENT})*)\s+FROM\s+arpemsbackup\s*\.\s*log_events"
    rf"\s+WHERE\s+{_EVENT_CONDITION}(?:\s+AND\s+{_EVENT_CONDITION})*\s*;?\s*$",
    re.IGNORECASE | re.DOTALL,
)


def backup_events_table(query: Optional[str]) -> Optional[str]:
    """'log_events' or 'log_events_summary' when a backup_mssql query reads the
    log events (FROM arpemsbackup.<table>), else None."""
    if not isinstance(query, str):
        return None
    match = _EVENTS_TABLE_RE.search(query)
    return match.group(1).lower() if match else None


def has_log_events_where(query: Optional[str]) -> bool:
    """Whether a backup_mssql query filters arpemsbackup.log_events with a WHERE (1.9.0+)."""
    return (
        backup_events_table(query) == "log_events"
        and re.search(r"\bWHERE\b", query, re.IGNORECASE) is not None
    )


BACKUP_QUERY_FORMS = {
    "backup_mssql": (
        _backup_query_re(1),
        "SELECT * | col1, col2, ... FROM [schema.]table "
        "[ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff]) | ASOF(lsn:<lsn>)]",
    ),
    "backup_rman": (
        _backup_query_re(2),
        "SELECT * | col1, col2, ... FROM [[container.]owner.]table",
    ),
}

# backup_mssql read modes that read the changes committed in the log backups
# instead of the rows of the table (adbc.arpemsbackup.read_mode, FastBCP 1.7.3+).
BACKUP_MSSQL_CHANGE_READ_MODES = frozenset(["changes", "net_changes", "deletes"])


def backup_driver_option_text(connect_string: Optional[str], name: str) -> Optional[str]:
    """Value of the driver option ``adbc.arpemsbackup.<name>`` in a backup_mssql
    --sourceconnectstring, unquoted, or None when it is absent."""
    if not connect_string:
        return None
    match = re.search(
        rf'(?:^|;)\s*adbc\.arpemsbackup\.{re.escape(name)}\s*=\s*("[^"]*"|[^;]*)',
        connect_string,
        re.IGNORECASE,
    )
    if not match:
        return None
    return match.group(1).strip().strip('"').strip()


def backup_driver_option(connect_string: Optional[str], name: str) -> Optional[str]:
    """As backup_driver_option_text, lower-cased: for the options that are keywords."""
    value = backup_driver_option_text(connect_string, name)
    return None if value is None else value.lower()


def backup_database_entries(database: Optional[str]) -> list:
    """The entries of a backup --database: names, paths or patterns separated by ';'."""
    if not isinstance(database, str):
        return []
    return [entry.strip() for entry in database.split(";") if entry.strip()]


def names_log_backups(database: Optional[str]) -> bool:
    """Whether a backup_mssql --database names log backups (.trn, any case)."""
    return any(entry.lower().endswith(".trn") for entry in backup_database_entries(database))


def has_backup_paths(database: Optional[str]) -> bool:
    """Whether a backup --database uses paths or the ** pattern."""
    return any(
        sep in entry for entry in backup_database_entries(database) for sep in ("/", "\\", "**")
    )


def native_source_type(source_type: str) -> str:
    """Return the native connection type behind an ADBC type (or the type itself)."""
    source_type = source_type.lower()
    return ADBC_NATIVE_TYPES.get(source_type, source_type)


class OutputFormat(CaseInsensitiveEnum):
    """Output file formats supported by FastBCP."""

    CSV = "csv"
    TSV = "tsv"
    JSON = "json"
    BSON = "bson"
    PARQUET = "parquet"
    XLSX = "xlsx"
    BINARY = "binary"


class ParallelismMethod(CaseInsensitiveEnum):
    """Parallelism methods for data distribution."""

    CTID = "Ctid"  # PostgreSQL-specific (deprecated in 1.4, use Physical)
    DATA_DRIVEN = "DataDriven"  # Distribute by distinct key values
    NTILE = "Ntile"  # Even distribution
    NZ_DATA_SLICE = "NZDataSlice"  # Netezza-specific (deprecated in 1.4)
    NONE = "None"  # No parallelism
    PHYSLOC = "Physloc"  # SQL Server physical location (deprecated in 1.4)
    RANDOM = "Random"  # Random distribution using modulo
    RANGE_ID = "RangeId"  # Numeric range distribution
    ROWID = "Rowid"  # Oracle-specific (deprecated in 1.4)
    TIMEPARTITION = "Timepartition"  # Time-based partitioning for temporal data
    DB_PARTITION = "DBPartition"  # Native table partitions (FastBCP 1.3+)
    PHYSICAL = "Physical"  # Physical row location, resolved per engine (1.4+)


class StorageTarget(CaseInsensitiveEnum):
    """Storage targets for output files."""

    LOCAL = "local"
    S3 = "s3"
    S3_COMPATIBLE = "s3compatible"
    AZURE_BLOB = "azure_blob"
    AZURE_DATALAKE = "azure_datalake"
    FABRIC_ONELAKE = "fabric_onelake"
    GCS = "gcs"


class ParquetCompression(CaseInsensitiveEnum):
    """Parquet compression algorithms."""

    NONE = "None"
    SNAPPY = "Snappy"
    BROTLI = "Brotli"
    GZIP = "Gzip"
    LZ4 = "Lz4"
    LZ4_RAW = "Lz4Raw"
    ZSTD = "Zstd"


class LogLevel(CaseInsensitiveEnum):
    """Log level for FastBCP output."""

    INFORMATION = "Information"
    DEBUG = "Debug"
    VERBOSE = "Verbose"


class DecimalSeparator(str, Enum):
    """Decimal separator for numeric output."""

    DOT = "."
    COMMA = ","


class ApplicationIntent(CaseInsensitiveEnum):
    """SQL Server application intent."""

    READ_ONLY = "ReadOnly"
    READ_WRITE = "ReadWrite"


class BoolFormat(CaseInsensitiveEnum):
    """Boolean output format."""

    AUTOMATIC = "automatic"
    TRUE_FALSE = "true/false"
    ONE_ZERO = "1/0"
    T_F = "t/f"


class SourceConnectionConfig(BaseModel):
    """Source database connection configuration."""

    type: str = Field(..., description="Source connection type")
    server: Optional[str] = Field(
        None, description="Server address (host:port or host\\instance)"
    )
    database: str = Field(..., description="Database name")
    schema: Optional[str] = Field(None, description="Schema name")
    table: Optional[str] = Field(
        None, description="Table name (optional if query provided)"
    )
    query: Optional[str] = Field(None, description="SQL query (alternative to table)")
    user: Optional[str] = Field(None, description="Username for authentication")
    password: Optional[str] = Field(None, description="Password for authentication")
    trusted_auth: bool = Field(
        False, description="Use trusted authentication (Windows)"
    )
    connect_string: Optional[str] = Field(
        None, description="Full connection string (alternative)"
    )
    dsn: Optional[str] = Field(None, description="ODBC DSN name")
    provider: Optional[str] = Field(None, description="OleDB provider name")
    application_intent: Optional[ApplicationIntent] = Field(
        None, description="SQL Server application intent"
    )

    @field_validator("type", mode="before")
    @classmethod
    def normalize_type(cls, v):
        """Connection types are case-insensitive (FastBCP 1.7+); emit them in lower case."""
        return v.strip().lower() if isinstance(v, str) else v

    @model_validator(mode="after")
    def validate_source_type_rules(self):
        """Connection rules of the ADBC and backup connection types."""
        source_type = self.type
        if source_type in NO_TRUSTED_AUTH_TYPES and self.trusted_auth:
            raise ValueError(
                f"-C {source_type} does not support trusted (-A) authentication: "
                f"give -U and -X (user and password)"
            )
        if source_type in DATABASE_REQUIRED_TYPES and not self.database.strip():
            raise ValueError(
                f"-C {source_type} needs the database name (-I / --sourcedatabase)"
            )
        if source_type in BACKUP_TYPES:
            # No database login: trusted_auth (both types) and user / password (backup_rman) are
            # not used, and FastBCP ignores them rather than refusing them, so they are not
            # rejected here either.
            # backup_mssql can also take the directory and the files as driver
            # options (adbc.arpemsbackup.path / .file in --sourceconnectstring),
            # as the docs do to read the changes of a table.
            files_in_options = source_type == "backup_mssql" and (
                backup_driver_option(self.connect_string, "path") is not None
                and backup_driver_option(self.connect_string, "file") is not None
            )
            if files_in_options:
                return self
            if source_type == "backup_mssql" and not self.server:
                raise ValueError(
                    "backup_mssql needs 'server': the directory of the backup files "
                    "(e.g. 'D:\\Backups\\MSSQL' or '/var/opt/mssql/backup')"
                )
            if not self.database.strip():
                raise ValueError(
                    f"{source_type} needs 'database': the backup file names or "
                    f"patterns, separated by ';'"
                )
        return self

    @model_validator(mode="after")
    def validate_mutual_exclusivity(self):
        """Validate mutually exclusive connection parameters."""
        # FastBCP 1.8.1 refuses a secret reference in --sourcepassword next to a
        # connection string for every type, the backup types included.
        if self.connect_string and is_secret_reference(self.password):
            raise ValueError(
                "password is not used with connect_string: the secret would not be "
                "read. Put the reference in the connect_string, as the whole value of "
                "a key (e.g. 'Password={secret:wincred:DWH_reader}') or as the "
                "password of the user in a uri= "
                "('uri=postgresql://reader:{secret:file:pg_reader}@host:5432/db')"
            )
        # connect_string excludes individual connection params. With the
        # backup types it only sets driver options, next to --server (and the
        # key file in --user / --password for backup_mssql).
        if self.connect_string:
            conflicts = []
            backup = self.type in BACKUP_TYPES
            if self.dsn:
                conflicts.append("dsn")
            if self.provider:
                conflicts.append("provider")
            if self.server and not backup:
                conflicts.append("server")
            if self.user and not backup:
                conflicts.append("user")
            if self.password and not backup:
                conflicts.append("password")
            if self.trusted_auth:
                conflicts.append("trusted_auth")
            if conflicts:
                raise ValueError(
                    f"connect_string cannot be used with: {', '.join(conflicts)}"
                )

        # dsn excludes provider and server
        if self.dsn:
            conflicts = []
            if self.provider:
                conflicts.append("provider")
            if self.server:
                conflicts.append("server")
            if conflicts:
                raise ValueError(f"dsn cannot be used with: {', '.join(conflicts)}")

        # trusted_auth excludes user and password
        if self.trusted_auth:
            conflicts = []
            if self.user:
                conflicts.append("user")
            if self.password:
                conflicts.append("password")
            if conflicts:
                raise ValueError(
                    f"trusted_auth cannot be used with: {', '.join(conflicts)}"
                )

        return self

    @model_validator(mode="after")
    def validate_authentication(self):
        """Ensure either credentials or trusted auth is provided."""
        # Backup files have no database login
        if self.type in BACKUP_TYPES:
            return self
        if not self.trusted_auth and not self.connect_string and not self.dsn:
            if not self.user:
                raise ValueError(
                    "Either user/password, trusted_auth, connect_string, or dsn must be provided"
                )
        return self


class OutputConfig(BaseModel):
    """Output file configuration."""

    format: OutputFormat = Field(..., description="Output file format")
    file_output: Optional[str] = Field(None, description="Output file path")
    directory: Optional[str] = Field(None, description="Output directory path")
    delimiter: Optional[str] = Field(None, description="Field delimiter (CSV/TSV)")
    quotes: Optional[str] = Field(None, description="Quote character")
    encoding: Optional[str] = Field(None, description="Output file encoding")
    no_header: bool = Field(False, description="Omit header row (CSV/TSV)")
    decimal_separator: Optional[DecimalSeparator] = Field(
        None, description="Decimal separator for numeric values"
    )
    date_format: Optional[str] = Field(None, description="Date format string")
    bool_format: Optional[BoolFormat] = Field(None, description="Boolean output format")
    parquet_compression: Optional[ParquetCompression] = Field(
        None, description="Parquet compression algorithm"
    )
    timestamped: bool = Field(False, description="Add timestamp to output filename")
    merge: bool = Field(False, description="Merge parallel output files")

    @model_validator(mode="after")
    def validate_output_destination(self):
        """Ensure at least file_output or directory is provided."""
        if not self.file_output and not self.directory:
            raise ValueError(
                "At least one of 'file_output' or 'directory' must be provided"
            )
        return self

    @model_validator(mode="after")
    def validate_parquet_compression(self):
        """Validate parquet_compression is only used with parquet format."""
        if self.parquet_compression and self.format != OutputFormat.PARQUET:
            raise ValueError("parquet_compression can only be used with parquet format")
        return self

    @model_validator(mode="after")
    def validate_delimiter_format(self):
        """Validate delimiter is only meaningful for CSV/TSV."""
        if self.delimiter and self.format not in (OutputFormat.CSV, OutputFormat.TSV):
            raise ValueError("delimiter is only meaningful for csv or tsv formats")
        return self

    @model_validator(mode="after")
    def validate_no_header_format(self):
        """Validate no_header is only meaningful for CSV/TSV."""
        if self.no_header and self.format not in (OutputFormat.CSV, OutputFormat.TSV):
            raise ValueError("no_header is only meaningful for csv or tsv formats")
        return self


class ExportOptions(BaseModel):
    """Options for data export execution."""

    method: ParallelismMethod = Field(
        ParallelismMethod.NONE, description="Parallelism method"
    )
    distribute_key_column: Optional[str] = Field(
        None, description="Column for data distribution (required for some methods)"
    )
    degree: int = Field(
        1,
        description="Parallelism degree: number of parallel workers",
    )
    run_id: Optional[str] = Field(
        None, description="Run ID for logging and tracking purposes"
    )
    data_driven_query: Optional[str] = Field(
        None, description="Custom SQL query for DataDriven parallelism method"
    )
    settings_file: Optional[str] = Field(
        None, description="Path to custom settings JSON file"
    )
    log_level: Optional[LogLevel] = Field(None, description="Override log level")
    no_banner: bool = Field(False, description="Suppress the FastBCP banner")
    license_path: Optional[str] = Field(None, description="Path or URL to license file")
    cloud_profile: Optional[str] = Field(None, description="Cloud storage profile name")

    @model_validator(mode="after")
    def validate_distribute_key_requirements(self):
        """Validate distribute key column requirements."""
        methods_requiring_key = {
            ParallelismMethod.DATA_DRIVEN,
            ParallelismMethod.RANDOM,
            ParallelismMethod.RANGE_ID,
            ParallelismMethod.NTILE,
            ParallelismMethod.TIMEPARTITION,
        }

        if self.method in methods_requiring_key and not self.distribute_key_column:
            raise ValueError(
                f"Method '{self.method.value}' requires distribute_key_column"
            )

        return self

    @model_validator(mode="after")
    def validate_data_driven_query(self):
        """Validate data_driven_query is only used with DataDriven method."""
        if self.data_driven_query and self.method != ParallelismMethod.DATA_DRIVEN:
            raise ValueError(
                "data_driven_query can only be used with the DataDriven method"
            )
        return self


class ExportRequest(BaseModel):
    """Complete export request with source, output, and options."""

    source: SourceConnectionConfig = Field(
        ..., description="Source database configuration"
    )
    output: OutputConfig = Field(..., description="Output file configuration")
    options: ExportOptions = Field(
        default_factory=ExportOptions, description="Export execution options"
    )

    @model_validator(mode="after")
    def validate_source_table_or_query(self):
        """Ensure source has exactly one of table or query."""
        has_table = bool(self.source.table)
        has_query = bool(self.source.query)
        count = sum([has_table, has_query])

        if count == 0:
            raise ValueError("Source must specify either 'table' or 'query'")
        if count > 1:
            raise ValueError("Source must specify only one of 'table' or 'query'")
        return self

    @model_validator(mode="after")
    def validate_adbc_output_format(self):
        """ADBC and backup connection types only produce Parquet output."""
        source_type = self.source.type.lower()
        if (
            source_type in PARQUET_ONLY_TYPES
            and self.output.format != OutputFormat.PARQUET
        ):
            if source_type in ADBC_NATIVE_TYPES:
                alternative = (
                    f", or the native '{ADBC_NATIVE_TYPES[source_type]}' connection "
                    f"type for other formats"
                )
            elif source_type == "adbc_db2":
                alternative = (
                    ", or the 'odbc' connection type with IBM's Db2 ODBC driver "
                    "for other formats"
                )
            elif source_type == "adbc_informix":
                alternative = (
                    ", or the 'odbc' connection type with an ODBC driver for Informix "
                    "(FastBCP 1.9+ writes Informix SQL for it) for other formats"
                )
            else:
                alternative = ""
            raise ValueError(
                f"Connection type '{source_type}' only supports parquet output, "
                f"not '{self.output.format.value}'. Use format 'parquet'"
                f"{alternative}."
            )
        return self

    @model_validator(mode="after")
    def validate_backup_source(self):
        """Backup files: methods None or Physical, restricted --query, ASOF(...)
        with backup_mssql only (1.8.1+)."""
        source_type = self.source.type.lower()
        if source_type not in BACKUP_TYPES:
            return self
        method = self.options.method.value
        if method not in BACKUP_METHODS:
            raise ValueError(
                f"{method} method is not available with connection type "
                f"{source_type} ==> use method None or Physical (resolved to Pages)"
            )
        if self.source.query:
            query, point = extract_asof(self.source.query)
            if point:
                self._check_point_in_time(source_type, point)
            pattern, form = BACKUP_QUERY_FORMS[source_type]
            if source_type == "backup_mssql" and has_log_events_where(query):
                # The one backup query with a WHERE (1.9.0+), in the form the driver takes
                if not _LOG_EVENTS_WHERE_RE.match(query):
                    raise ValueError(
                        f"With backup_mssql, a WHERE is read on arpemsbackup.log_events only, "
                        f"in the form {LOG_EVENTS_WHERE_FORM}; the driver refuses any other"
                    )
            elif not pattern.match(query):
                raise ValueError(
                    f"With {source_type}, 'query' is limited to {form} "
                    f"(no WHERE, JOIN or other clause); give 'schema' and 'table' "
                    f"to export the whole table"
                )
        # The changes of a table (adbc.arpemsbackup.read_mode, 1.7.3+): read on
        # one thread, and never with the log applied.
        read_mode = backup_driver_option(self.source.connect_string, "read_mode")
        if source_type == "backup_mssql" and read_mode in BACKUP_MSSQL_CHANGE_READ_MODES:
            if method != "None":
                raise ValueError(
                    f"adbc.arpemsbackup.read_mode={read_mode} reads the changes of a "
                    f"table with the parallel method None only, not {method}"
                )
            if backup_driver_option(self.source.connect_string, "restore_log") == "true":
                raise ValueError(
                    f"adbc.arpemsbackup.read_mode={read_mode} reads the log backups as "
                    f"they are: it cannot be combined with adbc.arpemsbackup.restore_log=true "
                    f"(nor with FASTBCP_APPLY_SOURCEDB_LOGS=true)"
                )
        return self

    def _check_point_in_time(self, source_type: str, point: str) -> None:
        """ASOF(...) of a backup query: what FastBCP or its driver refuses."""
        if source_type != "backup_mssql":
            raise ValueError(
                f"ASOF(...) reads a SQL Server backup at a point in time: source "
                f"type backup_mssql only, not {source_type}"
            )
        connect_string = self.source.connect_string
        given = backup_driver_option_text(connect_string, "restore_point")
        if given:
            raise ValueError(
                f"The query reads ASOF({point}) and connect_string sets "
                f"adbc.arpemsbackup.restore_point={given}: give the point once"
            )
        if backup_driver_option(connect_string, "restore_log") == "false":
            raise ValueError(
                f"ASOF({point}) applies the log up to that point: it cannot be combined "
                f"with adbc.arpemsbackup.restore_log=false"
            )

    @model_validator(mode="after")
    def validate_method_compatibility(self):
        """Validate parallelism method compatibility with source database."""
        method = self.options.method
        # ADBC types use the parallel planning of their native counterpart
        source_type = native_source_type(self.source.type)

        # Ctid is PostgreSQL-specific
        if method == ParallelismMethod.CTID and source_type not in [
            "pgsql",
            "pgcopy",
        ]:
            raise ValueError(
                f"Method 'Ctid' only works with PostgreSQL sources, not '{source_type}'"
            )

        # Rowid is Oracle-specific
        if method == ParallelismMethod.ROWID and source_type not in [
            "oraodp",
        ]:
            raise ValueError(
                f"Method 'Rowid' only works with Oracle sources, not '{source_type}'"
            )

        # NZDataSlice is Netezza-specific
        if method == ParallelismMethod.NZ_DATA_SLICE and source_type not in [
            "nzcopy",
            "nzoledb",
            "nzsql",
        ]:
            raise ValueError(
                f"Method 'NZDataSlice' only works with Netezza sources, not '{source_type}'"
            )

        # DBPartition reads the native partitions of a table
        if method == ParallelismMethod.DB_PARTITION:
            if (
                source_type not in DBPARTITION_SOURCES
                and source_type not in DBPARTITION_FALLBACK_SOURCES
            ):
                raise ValueError(
                    f"Method 'DBPartition' only works with SQL Server, PostgreSQL, "
                    f"Oracle, MySQL, Teradata and Db2 (adbc_db2) sources, not "
                    f"'{self.source.type}'"
                )
            if not self.source.schema or not self.source.table:
                raise ValueError(
                    "Method 'DBPartition' requires both 'schema' and 'table' "
                    "(it reads the table's partitions; 'query' is not allowed)"
                )

        # Physloc is SQL Server-specific
        if method == ParallelismMethod.PHYSLOC and source_type not in [
            "mssql",
            "oledb",
            "odbc",
            "msoledbsql",
        ]:
            raise ValueError(
                f"Method 'Physloc' only works with SQL Server sources (mssql, oledb, odbc, msoledbsql), not '{source_type}'"
            )

        # Physical resolves to Ctid / Rowid / Physloc / NZDataSlice from the
        # connection type (FastBCP 1.4+), and to Pages for backup files (1.5+)
        if method == ParallelismMethod.PHYSICAL:
            if source_type not in PHYSICAL_STRATEGIES:
                hint = (
                    " FastBCP cannot identify the engine behind odbc/oledb: use a "
                    "native connection type."
                    if source_type in ("odbc", "oledb")
                    else ""
                )
                raise ValueError(
                    f"Method 'Physical' only works with PostgreSQL, Oracle, SQL Server, "
                    f"Netezza, SQL Server backup and Oracle RMAN backup sources, not "
                    f"'{self.source.type}'.{hint}"
                )

        # Since FastBCP 1.4, Physical, Physloc and Rowid need schema + table. Not
        # on backup files: the driver slices the table its query names.
        if source_type not in BACKUP_TYPES and method in (
            ParallelismMethod.PHYSICAL,
            ParallelismMethod.PHYSLOC,
            ParallelismMethod.ROWID,
        ) and (not self.source.schema or not self.source.table):
            raise ValueError(
                f"Method '{method.value}' requires both 'schema' and 'table' "
                f"(FastBCP splits the table on its physical row location; "
                f"'query' is not allowed)"
            )

        return self


class ParallelismSuggestionRequest(BaseModel):
    """Request for parallelism method suggestion."""

    source_type: str = Field(..., description="Source database type")
    has_numeric_key: bool = Field(
        ..., description="Whether table has a numeric key column"
    )
    has_identity_column: bool = Field(
        False, description="Whether table has an identity/auto-increment column"
    )
    table_size_estimate: str = Field(
        ..., description="Table size: 'small', 'medium', or 'large'"
    )

    @field_validator("table_size_estimate")
    @classmethod
    def validate_table_size(cls, v):
        """Validate table size estimate."""
        if v not in ["small", "medium", "large"]:
            raise ValueError(
                "Table size estimate must be 'small', 'medium', or 'large'"
            )
        return v
