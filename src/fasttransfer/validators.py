"""
Input validation for FastTransfer MCP Server.

This module provides Pydantic models and enums for validating
all FastTransfer parameters and ensuring parameter compatibility.
"""

import re
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, field_validator, model_validator

from src.base.backup_asof import asof_point, extract_asof, strip_comments  # noqa: F401
from src.base.backup_changes import changes_of, extract_changes  # noqa: F401
from src.base.secret_references import (  # noqa: F401
    is_secret_reference,
    secret_references,
    secret_store,
)


# Bounds of --degree in the FastTransfer parser (BoundedValueArgument, inclusive).
DEGREE_MIN = -32
DEGREE_MAX = 1024

class SourceConnectionType(str, Enum):
    """Source database connection types supported by FastTransfer."""

    CLICKHOUSE = "clickhouse"
    DUCKDB = "duckdb"
    DUCKDB_STREAM = "duckdbstream"
    HANA = "hana"
    MSSQL = "mssql"
    MSOLEDBSQL = "msoledbsql"
    MYSQL = "mysql"
    NETEZZA_OLEDB = "nzoledb"
    NETEZZA_SQL = "nzsql"
    NETEZZA_BULK = "nzbulk"
    ODBC = "odbc"
    OLEDB = "oledb"
    ORACLE_ODP = "oraodp"
    POSTGRES_COPY = "pgcopy"
    POSTGRES = "pgsql"
    TERADATA = "teradata"
    # ADBC connection types (FastTransfer 1.0+): the bundled Arpe ADBC drivers.
    # Only with an adbc_* target.
    ADBC_MSSQL = "adbc_mssql"  # ArpeMSSQL
    ADBC_PGSQL = "adbc_pgsql"  # ArpePGSQL
    ADBC_ORACLE = "adbc_oracle"  # ArpeOracle
    ADBC_NETEZZA = "adbc_netezza"  # ArpeNetezza
    ADBC_DB2 = "adbc_db2"  # ArpeDb2, Db2 for LUW (no native counterpart)
    ADBC_TERADATA = "adbc_teradata"  # ArpeTeradata
    ADBC_INFORMIX = "adbc_informix"  # ArpeInformix, FastTransfer 1.3+ (no native counterpart)
    # Backup files read without restoring them (FastTransfer 1.1+), through
    # the bundled backup drivers. Source only, and only with an adbc_* target.
    BACKUP_MSSQL = "backup_mssql"  # SQL Server .bak files (ArpeMSBackup)
    BACKUP_RMAN = "backup_rman"  # Oracle RMAN backup sets (ArpeOraBackup)


class TargetConnectionType(str, Enum):
    """Target database connection types supported by FastTransfer."""

    CLICKHOUSE_BULK = "clickhousebulk"
    DUCKDB = "duckdb"
    HANA_BULK = "hanabulk"
    MSSQL_BULK = "msbulk"
    MYSQL_BULK = "mysqlbulk"
    NETEZZA_BULK = "nzbulk"
    ORACLE_BULK = "orabulk"
    ORACLE_DIRECT = "oradirect"
    POSTGRES_COPY = "pgcopy"
    POSTGRES = "pgsql"
    TERADATA = "teradata"
    # ADBC connection types (FastTransfer 1.0+). Only with an adbc_* source.
    ADBC_MSSQL = "adbc_mssql"
    ADBC_PGSQL = "adbc_pgsql"
    ADBC_ORACLE = "adbc_oracle"
    ADBC_NETEZZA = "adbc_netezza"
    ADBC_DB2 = "adbc_db2"
    ADBC_TERADATA = "adbc_teradata"
    ADBC_INFORMIX = "adbc_informix"  # FastTransfer 1.3+


class ParallelismMethod(str, Enum):
    """Parallelism methods for data distribution."""

    CTID = "Ctid"  # PostgreSQL-specific (deprecated in 1.0, use Physical)
    DATA_DRIVEN = "DataDriven"  # Distribute by distinct key values
    NTILE = "Ntile"  # Even distribution
    NZ_DATA_SLICE = "NZDataSlice"  # Netezza-specific (deprecated in 1.0)
    NONE = "None"  # No parallelism
    PHYSLOC = "Physloc"  # SQL Server physical location (deprecated in 1.0)
    RANDOM = "Random"  # Random distribution using modulo
    RANGE_ID = "RangeId"  # Numeric range distribution
    ROWID = "Rowid"  # Oracle-specific (deprecated in 1.0)
    DB_PARTITION = "DBPartition"  # Native table partitions (FastTransfer 0.18+)
    TIMEPARTITION = "Timepartition"  # Time parts of a date column (FastTransfer 0.18+)
    PHYSICAL = "Physical"  # Physical row location, resolved per engine (1.0+)


# Each ADBC connection type with a native counterpart maps to the native type
# of the same engine: FastTransfer picks its SQL (catalog queries, parallel
# planning) by engine, so the parallel methods follow the native source.
ADBC_NATIVE_TYPES = {
    "adbc_mssql": "mssql",
    "adbc_pgsql": "pgsql",
    "adbc_oracle": "oraodp",
    "adbc_netezza": "nzsql",
    "adbc_teradata": "teradata",
}

# Every ADBC connection type (FastTransfer 1.0+, adbc_informix 1.3+); adbc_db2
# and adbc_informix have no native twin.
# ADBC moves Arrow batches from one driver to the other: both ends must be adbc_*,
# or one of them DuckDB (FastTransfer 1.4+).
ADBC_TYPES = frozenset([*ADBC_NATIVE_TYPES, "adbc_db2", "adbc_informix"])

# ADBC types whose driver has no integrated / Kerberos logon.
NO_TRUSTED_AUTH_TYPES = frozenset(["adbc_netezza", "adbc_informix"])

# Backup source types (FastTransfer 1.1+): --sourceserver is the directory of
# the backup files and --sourcedatabase their names or patterns. The drivers
# return Arrow batches, which only an adbc_* target loads, or duckdb (1.4+).
BACKUP_TYPES = frozenset(["backup_mssql", "backup_rman"])

# DuckDB on one side of an adbc_* or backup type (FastTransfer 1.4+)
DUCKDB_SOURCE_TYPES = frozenset(["duckdb", "duckdbstream"])
DUCKDB_TARGET_TYPE = "duckdb"


def is_duckdb_arrow_pair(source_type: str, target_type: str) -> bool:
    """True for a pair that needs FastTransfer 1.4: DuckDB with an adbc_* or a backup type."""
    return (
        target_type == DUCKDB_TARGET_TYPE and source_type in ADBC_TYPES | BACKUP_TYPES
    ) or (source_type in DUCKDB_SOURCE_TYPES and target_type in ADBC_TYPES)

# Parallel methods of a backup source: a backup has no SQL engine to split it.
BACKUP_METHODS = ("None", "Physical")

# --query accepted by the backup source types (FastTransfer 1.3 checks it before
# opening the backup): the columns of one table, by name or *, then the filters
# the drivers apply. ASOF(...), CHANGES(...) and the comments are taken out
# before this check. Which columns a WHERE may name is the driver's to say.
_IDENT = r'(?:\[[^\]]+\]|"[^"]+"|(?:[^\W\d]|[#@])[\w$#@]*)'
_LITERAL = r"(?:N?'(?:[^']|'')*'|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|TRUE\b|FALSE\b)"
_FILTER = (
    rf"{_IDENT}(?:\s*(?:>=|<=|=|>|<)\s*{_LITERAL}"
    rf"|\s+BETWEEN\s+{_LITERAL}\s+AND\s+{_LITERAL}"
    rf"|\s+IN\s*\(\s*{_LITERAL}(?:\s*,\s*{_LITERAL})*\s*\))"
)
_NO_ROWS = r"1\s*=\s*0"
_WHERE = rf"(?:\s+WHERE\s+(?:{_NO_ROWS}|{_FILTER}(?:\s+AND\s+{_FILTER})*))?"


def _backup_query_re(max_qualifiers: int) -> "re.Pattern[str]":
    return re.compile(
        rf"^\s*SELECT\s+(?:TOP\s+(?:\d+|\(\s*\d+\s*\))\s+)?(?:\*|{_IDENT}(?:\s*,\s*{_IDENT})*)"
        rf"\s+FROM\s+{_IDENT}(?:\s*\.\s*{_IDENT}){{0,{max_qualifiers}}}{_WHERE}\s*;?\s*$",
        re.IGNORECASE | re.DOTALL,
    )


BACKUP_QUERY_FORMS = {
    "backup_mssql": (
        _backup_query_re(max_qualifiers=1),
        "SELECT [TOP n] * | col1, col2, ... FROM [schema.]table "
        "[ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff]) | ASOF(lsn:<lsn>) | "
        "CHANGES(FROMLSN:<lsn>, TOLSN:<lsn>, MODE:all|net|deletes_only)] [WHERE filters]",
    ),
    "backup_rman": (
        _backup_query_re(max_qualifiers=2),
        "SELECT [TOP n] * | col1, col2, ... FROM [[container.]owner.]table "
        "[CHANGES(FROMSCN:<scn>, TOSCN:<scn>, MODE:all|net|deletes_only)] [WHERE filters]",
    ),
}
_BACKUP_FILTERS = (
    "a filter being column =, >, >=, <, <= value, column BETWEEN value AND value or "
    "column IN (values), joined by AND, or WHERE 1 = 0"
)

# Oracle native providers: a secret holding both ' and " cannot be written in
# their connection string (FastTransfer stops and names the reference).
ORACLE_NATIVE_TYPES = frozenset(["oraodp", "orabulk", "oradirect"])


# --------------------------------------------------------------------------- #
# backup_mssql driver options and files
# --------------------------------------------------------------------------- #


def backup_driver_option(
    connect_string: Optional[str], name: str, driver: str = "arpemsbackup"
) -> Optional[str]:
    """Value of the driver option ``adbc.<driver>.<name>`` in a backup
    --sourceconnectstring, unquoted, or None when it is absent."""
    if not connect_string:
        return None
    match = re.search(
        rf'(?:^|;)\s*adbc\.{re.escape(driver)}\.{re.escape(name)}\s*=\s*("[^"]*"|[^;]*)',
        connect_string,
        re.IGNORECASE,
    )
    if not match:
        return None
    return match.group(1).strip().strip('"').strip()


def names_log_backups(files: Optional[str]) -> bool:
    """Whether backup files (names or patterns separated by ';') include log
    backups (.trn, any case), as FastTransfer 1.1.6+ looks for them."""
    if not isinstance(files, str):
        return False
    return any(
        entry.strip().strip('"').lower().endswith(".trn")
        for entry in files.split(";")
        if entry.strip()
    )


def backup_log_backups_given(source: dict) -> bool:
    """Whether a backup_mssql source names log backups: in --sourcedatabase, or
    in adbc.arpemsbackup.file of --sourceconnectstring, or as paths / URLs."""
    connect_string = source.get("connect_string")
    files = backup_driver_option(connect_string, "file") if connect_string else source.get("database")
    return names_log_backups(files) or backup_log_backups_as_paths(source)


# A .trn file in a path or a URL, before the query of a signed URL if any.
_TRN_IN_PATH = re.compile(r"\.trn(?=$|[?;,\"'\s|])", re.IGNORECASE)


def backup_log_backups_as_paths(source: dict) -> bool:
    """Whether log backups are given as paths or URLs, in the uri= or the
    adbc.arpemsbackup.path of --sourceconnectstring (applied from 1.2.4)."""
    connect_string = source.get("connect_string")
    if not connect_string:
        return False
    uri = re.search(r'(?:^|;)\s*uri\s*=\s*("[^"]*"|[^;]*)', connect_string, re.IGNORECASE)
    values = (uri.group(1) if uri else None, backup_driver_option(connect_string, "path"))
    return any(value and _TRN_IN_PATH.search(value) for value in values)


# Connection types whose --sourceserver / --targetserver names a SQL Server
# (FastTransfer 1.1 checks its syntax before any connection); oledb counts
# with a SQL Server provider only.
MSSQL_SERVER_TYPES = frozenset(["mssql", "msbulk", "msoledbsql", "adbc_mssql"])
MSSQL_OLEDB_PROVIDER_PREFIXES = ("MSOLEDBSQL", "SQLOLEDB", "SQLNCLI")
_INSTANCE_COLON_PORT = re.compile(r"^(?P<server>[^:,\\]+\\[^:,\\]+):(?P<port>\d{1,5})$")
_HOST_COLON_PORT = re.compile(r"^(?:\[[^\]]+\]|[^:,\\\[\]\s]+):\d{1,5}$")
_MSSQL_SERVER_FORMS = "host, host:port, host,port, host\\INSTANCE or host\\INSTANCE,port"


def is_mssql_server_type(connection_type: str, provider: Optional[str] = None) -> bool:
    """Whether the server of this connection type is a SQL Server name."""
    connection_type = (connection_type or "").lower()
    if connection_type in MSSQL_SERVER_TYPES:
        return True
    return connection_type == "oledb" and (provider or "").strip().upper().startswith(
        MSSQL_OLEDB_PROVIDER_PREFIXES
    )


def check_mssql_server(server: Optional[str]) -> Optional[str]:
    """Why FastTransfer 1.1 refuses this SQL Server name, or None when it is accepted."""
    name = (server or "").strip()
    if name[:4].lower() == "tcp:":
        rest = name[4:].strip()
        match = _INSTANCE_COLON_PORT.match(rest)
        instead = f"{match.group('server')},{match.group('port')}" if match else rest
        return (
            f"the tcp: prefix is not accepted (the connection is TCP anyway): use "
            f"'{instead}'. Accepted forms: {_MSSQL_SERVER_FORMS}"
        )
    match = _INSTANCE_COLON_PORT.match(name)
    if match:
        return (
            f"a port after a named instance is written with a comma: use "
            f"'{match.group('server')},{match.group('port')}'. "
            f"Accepted forms: {_MSSQL_SERVER_FORMS}"
        )
    return None


def is_host_colon_port(server: Optional[str]) -> bool:
    """host:port (a name, an IPv4 address or a bracketed IPv6 address)."""
    return bool(_HOST_COLON_PORT.match((server or "").strip()))


# Connection types per Physical strategy (FastTransfer 1.0+; Pages for the
# backup sources, 1.1+). Physical is resolved from the source connection type;
# other sources are refused.
PHYSICAL_STRATEGIES = {
    "pgsql": "Ctid",
    "pgcopy": "Ctid",
    "oraodp": "Rowid",
    "mssql": "Physloc",
    "msoledbsql": "Physloc",
    "nzsql": "NZDataSlice",
    "nzbulk": "NZDataSlice",
    "nzoledb": "NZDataSlice",
    "backup_mssql": "Pages",
    "backup_rman": "Pages",
}

# Methods that split a table on its physical row location: Physical and the
# engine-specific names it replaces. A query given with them filters the table.
PHYSICAL_METHODS = frozenset(["Physical", "Ctid", "Rowid", "Physloc", "NZDataSlice"])

# Source types whose native partitions DBPartition can read (FastTransfer 0.18;
# adbc_db2: Db2 for LUW range partitioning, 1.0+). ADBC types follow their
# native counterpart. FastTransfer falls back to None (single stream) on any
# other source.
DB_PARTITION_SOURCES = frozenset(
    ["mssql", "msoledbsql", "pgsql", "pgcopy", "oraodp", "mysql", "teradata", "adbc_db2"]
)


def native_source_type(source_type: str) -> str:
    """Return the native connection type behind an ADBC type (or the type itself)."""
    source_type = source_type.lower()
    return ADBC_NATIVE_TYPES.get(source_type, source_type)


# Timepartition --distributekeycolumn tuple: (date_column,<time parts>), where the
# time parts are year | year,month | year,month,day | year,week.
TIMEPARTITION_GRANULARITIES = (
    ("year",),
    ("year", "month"),
    ("year", "month", "day"),
    ("year", "week"),
)
_TIMEPARTITION_TUPLE = re.compile(r"^\(\s*(?P<body>[^()]+?)\s*\)$")


def normalize_timepartition_key(value: str) -> str:
    """Validate a Timepartition tuple and return it in the documented form.

    Accepts e.g. ``"(order_date, year, month)"`` and returns
    ``"(order_date,year,month)"``. Raises ValueError on any other shape.
    """
    match = _TIMEPARTITION_TUPLE.match(value.strip())
    parts = [p.strip() for p in match.group("body").split(",")] if match else []
    column, granularity = (parts[0], tuple(p.lower() for p in parts[1:])) if parts else ("", ())
    if not column or granularity not in TIMEPARTITION_GRANULARITIES:
        raise ValueError(
            "Method 'Timepartition' needs distribute_key_column as a tuple of a "
            "date column and time parts: '(date_column,year)', "
            "'(date_column,year,month)', '(date_column,year,month,day)' or "
            f"'(date_column,year,week)', not '{value}'"
        )
    return "(" + ",".join((column,) + granularity) + ")"


class LoadMode(str, Enum):
    """Load mode for target table."""

    APPEND = "Append"  # Add to existing data
    TRUNCATE = "Truncate"  # Clear before loading
    # FastTransfer 1.1+: create the target table from the source when it does
    # not exist, then load it; truncate and load it when it exists.
    CREATE = "Create"
    # Alias of Create from 1.1 (it behaved like Append before).
    REPLACE = "Replace"
    # FastTransfer 1.5+: update the rows whose key is in the target, insert the others
    MERGE = "Merge"


# Load modes that create the target table when it is missing (FastTransfer 1.1+)
CREATE_LOAD_MODES = frozenset(["Create", "Replace"])
MERGE_LOAD_MODE = "Merge"


class InferDataType(str, Enum):
    """How load mode Create derives the column types (FastTransfer 1.1+)."""

    FAST = "fast"  # From the source metadata, no row is read (default)
    ALLVARCHAR = "allvarchar"  # Every column as text
    BEST = "best"  # Profiling scan of the source (Oracle and DuckDB sources)


class MapMethod(str, Enum):
    """Column mapping method."""

    POSITION = "Position"  # Map by position
    NAME = "Name"  # Map by name (case-insensitive)


class LogLevel(str, Enum):
    """Log level for FastTransfer output."""

    ERROR = "error"
    WARNING = "warning"
    INFORMATION = "information"
    DEBUG = "debug"
    VERBOSE = "verbose"


class ConnectionConfig(BaseModel):
    """Database connection configuration."""

    type: str = Field(..., description="Connection type (source or target)")
    server: Optional[str] = Field(
        None, description="Server address (host:port or host\\instance)"
    )
    database: str = Field(..., description="Database name")
    schema: Optional[str] = Field(None, description="Schema name")
    table: Optional[str] = Field(
        None, description="Table name (optional if query provided)"
    )
    query: Optional[str] = Field(None, description="SQL query (alternative to table)")
    file_input: Optional[str] = Field(
        None, description="File path for data input (alternative to table/query)"
    )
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

    @model_validator(mode="after")
    def validate_adbc_rules(self):
        """Connection rules of the ADBC connection types."""
        if self.type.lower() in NO_TRUSTED_AUTH_TYPES and self.trusted_auth:
            raise ValueError(
                f"{self.type} does not support trusted authentication: "
                f"give user and password (or a connect_string)"
            )
        return self

    @model_validator(mode="after")
    def validate_mssql_server(self):
        """SQL Server server names FastTransfer 1.1 refuses before any connection."""
        if (
            self.server
            and not self.connect_string
            and is_mssql_server_type(self.type, self.provider)
        ):
            error = check_mssql_server(self.server)
            if error:
                raise ValueError(f"server '{self.server}' ({self.type}): {error}")
        return self

    @model_validator(mode="after")
    def validate_mutual_exclusivity(self):
        """Validate mutually exclusive connection parameters."""
        # FastTransfer 1.2 refuses a secret reference in a password option when the
        # connection string of the same side is given: the option is not used then.
        if self.connect_string and is_secret_reference(self.password):
            raise ValueError(
                "password is not used with connect_string: the secret would not be "
                "read. Put the reference in the connect_string, as the whole value of "
                "a key (e.g. 'Password={secret:wincred:DWH_loader}') or as the "
                "password of the user in a uri= "
                "('uri=postgresql://loader:{secret:file:pg_loader}@host:5432/db')"
            )
        # connect_string excludes individual connection params
        if self.connect_string:
            conflicts = []
            if self.dsn:
                conflicts.append("dsn")
            if self.provider:
                conflicts.append("provider")
            if self.server:
                conflicts.append("server")
            if self.user:
                conflicts.append("user")
            if self.password:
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

        # file_input excludes query
        if self.file_input and self.query:
            raise ValueError("file_input cannot be used with query")

        return self

    @model_validator(mode="after")
    def validate_authentication(self):
        """Ensure either credentials or trusted auth is provided."""
        # Backup files have no database login (user / password are the private
        # key of an encrypted backup_mssql backup). DuckDB has none either: the
        # password alone is the token of a remote DuckDB (quack:)
        if self.type.lower() in BACKUP_TYPES | DUCKDB_SOURCE_TYPES:
            return self
        if not self.trusted_auth and not self.connect_string and not self.dsn:
            if not self.user:
                raise ValueError(
                    "Either user/password, trusted_auth, connect_string, or dsn must be provided"
                )
        return self


class TransferOptions(BaseModel):
    """Options for data transfer execution."""

    method: ParallelismMethod = Field(
        ParallelismMethod.NONE, description="Parallelism method"
    )
    distribute_key_column: Optional[str] = Field(
        None, description="Column for data distribution (required for some methods)"
    )
    degree: int = Field(
        -2,
        description="Parallelism degree: 0=auto, >0=fixed, <0=CPU adaptive (e.g., -2=half CPUs)",
    )
    load_mode: LoadMode = Field(
        LoadMode.APPEND,
        description="Load mode: Append, Truncate, Create (1.1+), Merge (1.5+) or Replace (alias of Create)",
    )
    key_columns: Optional[str] = Field(
        None,
        description="With load mode Merge, the target columns that identify a row, separated by commas",
    )
    infer_data_type: Optional[InferDataType] = Field(
        None,
        description="With load mode Create, how the column types are derived: fast, allvarchar or best",
    )
    batch_size: Optional[int] = Field(
        None, ge=1, description="Batch size for bulk copy operations"
    )
    map_method: MapMethod = Field(
        MapMethod.POSITION, description="Column mapping method: Position or Name"
    )
    run_id: Optional[str] = Field(
        None, description="Run ID for logging and tracking purposes"
    )
    data_driven_query: Optional[str] = Field(
        None, description="Custom SQL query for DataDriven parallelism method"
    )
    use_work_tables: Optional[bool] = Field(
        None, description="Use intermediate work tables for CCI"
    )
    settings_file: Optional[str] = Field(
        None, description="Path to custom settings JSON file"
    )
    log_level: Optional[LogLevel] = Field(None, description="Override log level")
    no_banner: bool = Field(False, description="Suppress the FastTransfer banner")
    license_path: Optional[str] = Field(None, description="Path or URL to license file")

    @field_validator("degree")
    @classmethod
    def validate_degree(cls, v):
        """Validate parallelism degree: the FastTransfer parser bounds --degree to -32..1024."""
        if DEGREE_MIN <= v <= DEGREE_MAX:
            return v
        raise ValueError(
            f"Degree must be between {DEGREE_MIN} and {DEGREE_MAX}: 0 (all cores), "
            f"1 to {DEGREE_MAX} (fixed), or {DEGREE_MIN} to -1 (cores divided by the absolute value)"
        )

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
            hint = (
                ", a tuple such as '(order_date,year,month)'"
                if self.method == ParallelismMethod.TIMEPARTITION
                else ""
            )
            raise ValueError(
                f"Method '{self.method.value}' requires distribute_key_column{hint}"
            )

        if self.method == ParallelismMethod.TIMEPARTITION:
            self.distribute_key_column = normalize_timepartition_key(
                self.distribute_key_column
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


class TransferRequest(BaseModel):
    """Complete transfer request with source, target, and options."""

    source: ConnectionConfig = Field(..., description="Source database configuration")
    target: ConnectionConfig = Field(..., description="Target database configuration")
    options: TransferOptions = Field(
        default_factory=TransferOptions, description="Transfer execution options"
    )

    @model_validator(mode="after")
    def validate_source_table_or_query(self):
        """Ensure source has either table, query, or file_input."""
        has_table = bool(self.source.table)
        has_query = bool(self.source.query)
        has_file_input = bool(self.source.file_input)
        count = sum([has_table, has_query, has_file_input])

        if count == 0:
            raise ValueError(
                "Source must specify either 'table', 'query', or 'file_input'"
            )
        # The physical-location methods split the table itself: a query given
        # with the table filters it (FastTransfer sends both). Not on a backup
        # source, whose query cannot filter.
        table_with_filter = (
            has_table
            and has_query
            and not has_file_input
            and self.options.method.value in PHYSICAL_METHODS
            and self.source.type.lower() not in BACKUP_TYPES
        )
        if count > 1 and not table_with_filter:
            raise ValueError(
                "Source must specify only one of 'table', 'query', or 'file_input' "
                "(a 'query' can be added to 'table' only with the Physical method, "
                "to filter the table)"
            )
        return self

    @model_validator(mode="after")
    def validate_adbc_pairing(self):
        """ADBC connection types work as a pair (FastTransfer 1.0+), or with DuckDB (1.4+)."""
        source_type = self.source.type.lower()
        target_type = self.target.type.lower()
        source_is_adbc = source_type in ADBC_TYPES
        target_is_adbc = target_type in ADBC_TYPES
        if target_type in BACKUP_TYPES:
            raise ValueError(
                f"{self.target.type} is a source connection type only: a backup "
                f"cannot be a target"
            )
        # Backup sources (FastTransfer 1.1+) return Arrow batches, which only
        # an ADBC target loads, or duckdb (1.4+)
        if is_duckdb_arrow_pair(source_type, target_type):
            pass
        elif source_type in BACKUP_TYPES:
            if not target_is_adbc:
                raise ValueError(
                    f"Source type {self.source.type} reads a backup, which returns "
                    f"Arrow batches: the target must be an ADBC type (adbc_mssql, "
                    f"adbc_pgsql, adbc_oracle, adbc_netezza, adbc_db2, "
                    f"adbc_teradata or adbc_informix) or duckdb (1.4+), not {self.target.type}"
                )
        elif source_is_adbc != target_is_adbc:
            raise ValueError(
                f"ADBC connection types (adbc_*) cannot be mixed with other types: "
                f"source is {self.source.type}, target is {self.target.type}. "
                f"Use adbc_* on both the source and the target, or on neither "
                f"(from FastTransfer 1.4, one of the two can be DuckDB)"
            )
        if target_is_adbc and self.options.use_work_tables:
            raise ValueError(
                f"use_work_tables is not available with an ADBC target "
                f"({self.target.type}): the parallel streams load the target table directly"
            )
        if (
            target_type == DUCKDB_TARGET_TYPE
            and (self.target.server or "").strip().lower().startswith("quack:")
            and self.options.use_work_tables
        ):
            raise ValueError("use_work_tables is not available with a remote DuckDB target (quack:)")
        return self

    @model_validator(mode="after")
    def validate_backup_source(self):
        """Backup sources (FastTransfer 1.1+): methods None or Physical, restricted query,
        ASOF(...) with backup_mssql only (1.1.6+), CHANGES(...) (1.3+)."""
        source_type = self.source.type.lower()
        if source_type not in BACKUP_TYPES:
            # ASOF(lsn:|ts:) is a point in time of a SQL Server backup: FastTransfer
            # would send the clause to the source database as part of the SQL.
            if self.source.query and asof_point(self.source.query):
                raise ValueError(
                    f"ASOF(...) reads a SQL Server backup at a point in time: source "
                    f"type backup_mssql only, not {self.source.type}"
                )
            return self
        method = self.options.method.value
        if method not in BACKUP_METHODS:
            raise ValueError(
                f"{method} method is not available with source type "
                f"{self.source.type}: a backup has no SQL engine to split it ==> "
                f"use method None or Physical"
            )
        if self.source.query:
            query, point = extract_asof(self.source.query)
            if point and source_type != "backup_mssql":
                raise ValueError(
                    f"ASOF(...) reads a SQL Server backup at a point in time: source "
                    f"type backup_mssql only, not {self.source.type}"
                )
            if point:
                given = backup_driver_option(self.source.connect_string, "restore_point")
                if given:
                    raise ValueError(
                        f"The query reads ASOF({point}) and the source connect_string sets "
                        f"adbc.arpemsbackup.restore_point={given}: give the point once"
                    )
            query, changes = extract_changes(query, source_type)
            if changes:
                if point:
                    raise ValueError(
                        f"The query reads ASOF({point}) and CHANGES(...): the table at a "
                        f"point, or its changes between two, not both"
                    )
                driver = "arpeorabackup" if source_type == "backup_rman" else "arpemsbackup"
                if backup_driver_option(self.source.connect_string, "changes", driver):
                    raise ValueError(
                        f"The query reads CHANGES(...) and the source connect_string sets "
                        f"adbc.{driver}.changes: ask for the changes once"
                    )
            pattern, form = BACKUP_QUERY_FORMS[source_type]
            if not pattern.match(strip_comments(query)):
                raise ValueError(
                    f"With {self.source.type}, 'query' is limited to {form}, "
                    f"{_BACKUP_FILTERS} (no function, expression, alias, join, subquery, "
                    f"DISTINCT, GROUP BY, ORDER BY, OR or UNION); give 'schema' and 'table' "
                    f"to read the whole table"
                )
        return self

    @model_validator(mode="after")
    def validate_merge_of_changes(self):
        """Merge with the changes of a backup (1.5+): MODE:net, and __action in the query."""
        source_type = self.source.type.lower()
        if self.options.load_mode.value != MERGE_LOAD_MODE or source_type not in BACKUP_TYPES:
            return self
        driver = "arpeorabackup" if source_type == "backup_rman" else "arpemsbackup"
        changes = changes_of(self.source.query, source_type) or backup_driver_option(
            self.source.connect_string, "changes", driver
        )
        if changes and not re.search(r"\bMODE\s*:\s*'?net\b", changes, re.IGNORECASE):
            raise ValueError(
                "load_mode 'Merge' takes the net changes of a backup only, one row per key: "
                "write CHANGES(..., MODE:net)"
            )
        return self

    @model_validator(mode="after")
    def validate_target_requires_table(self):
        """Ensure target has schema and table specified.

        FastTransfer stops with 'Target Table is mandatory' / 'Target Schema is
        mandatory' before connecting when --targettable / --targetschema is missing.
        """
        if not self.target.table:
            raise ValueError("Target must specify 'table'")
        if not self.target.schema:
            raise ValueError(
                "Target must specify 'schema': FastTransfer requires --targetschema "
                "(for example 'dbo' on SQL Server, 'public' on PostgreSQL, 'main' on DuckDB)"
            )
        return self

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
                f"Method 'Ctid' only works with PostgreSQL sources, not '{self.source.type}'"
            )

        # Rowid is Oracle-specific
        if method == ParallelismMethod.ROWID and source_type not in [
            "oraodp",
        ]:
            raise ValueError(
                f"Method 'Rowid' only works with Oracle sources, not '{self.source.type}'"
            )

        # NZDataSlice is Netezza-specific
        if method == ParallelismMethod.NZ_DATA_SLICE and source_type not in [
            "nzoledb",
            "nzsql",
            "nzbulk",
        ]:
            raise ValueError(
                f"Method 'NZDataSlice' only works with Netezza sources, not '{self.source.type}'"
            )

        # Physloc is SQL Server-specific. odbc is accepted with this deprecated
        # name only: Physical cannot tell the engine behind an ODBC driver.
        if method == ParallelismMethod.PHYSLOC and source_type not in [
            "mssql",
            "odbc",
            "msoledbsql",
        ]:
            raise ValueError(
                f"Method 'Physloc' only works with SQL Server sources (mssql, msoledbsql, "
                f"adbc_mssql, or odbc to SQL Server), not '{self.source.type}'"
            )

        # Physical resolves to Ctid / Rowid / Physloc / NZDataSlice from the
        # source connection type (FastTransfer 1.0+); other sources are refused.
        if method == ParallelismMethod.PHYSICAL and source_type not in PHYSICAL_STRATEGIES:
            if source_type in ("odbc", "oledb"):
                raise ValueError(
                    f"Method 'Physical' cannot identify the source engine behind "
                    f"connection type '{self.source.type}': use a native connection type "
                    f"(pgsql, pgcopy, oraodp, mssql, msoledbsql, nzsql, nzbulk, nzoledb) "
                    f"or its adbc_* counterpart"
                )
            raise ValueError(
                f"Method 'Physical' is not supported for source connection type "
                f"'{self.source.type}': supported sources are PostgreSQL, Oracle, "
                f"SQL Server, Netezza, and the SQL Server and Oracle RMAN backups"
            )

        # Ctid, Rowid and Physloc split the table itself: schema and table are
        # mandatory, even with a query (which then filters the table). Netezza
        # (NZDataSlice) needs neither.
        strategy = (
            PHYSICAL_STRATEGIES.get(source_type)
            if method == ParallelismMethod.PHYSICAL
            else method.value
        )
        if strategy in ("Ctid", "Rowid", "Physloc") and (
            not self.source.schema or not self.source.table
        ):
            label = (
                f"Physical ({strategy})"
                if method == ParallelismMethod.PHYSICAL
                else method.value
            )
            raise ValueError(
                f"Method '{label}' requires both 'schema' and 'table' "
                f"(FastTransfer splits the table on its physical row location; "
                f"a 'query' can be added to filter that table)"
            )

        # DBPartition reads the native partitions of a table (FastTransfer 0.18+).
        # FastTransfer would silently fall back to None on other sources.
        if method == ParallelismMethod.DB_PARTITION:
            if source_type not in DB_PARTITION_SOURCES:
                raise ValueError(
                    f"Method 'DBPartition' only works with SQL Server (mssql, msoledbsql), "
                    f"PostgreSQL (pgsql, pgcopy), Oracle (oraodp), MySQL (mysql), "
                    f"Teradata (teradata), their adbc_* counterparts and Db2 for LUW "
                    f"(adbc_db2) sources, not '{self.source.type}' "
                    f"(FastTransfer would fall back to a single stream)"
                )
            if not self.source.schema or not self.source.table:
                raise ValueError(
                    "Method 'DBPartition' requires both 'schema' and 'table' "
                    "(it reads the table's partitions; 'query' and 'file_input' "
                    "are not allowed)"
                )

        return self

    @model_validator(mode="after")
    def validate_random_requires_numeric_key(self):
        """Random method requires numeric distribute key column."""
        if (
            self.options.method == ParallelismMethod.RANDOM
            and self.options.distribute_key_column
        ):
            # Note: We can't validate if column is numeric without database access
            pass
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
