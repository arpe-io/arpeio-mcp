"""
MCP server instructions injected into the AI's system context on connect.

This string is sent automatically in the InitializeResult response to
supporting clients (Claude, Cursor, etc.) — no tool call needed.
"""

INSTRUCTIONS = """\
arpeio-mcp provides four high-performance data tools for database export, \
transfer, lake pipelines, and cross-platform migration. Each tool wraps a \
native CLI binary with parallel execution support. It also documents the \
Arpe ADBC drivers (ArpeMSSQL, ArpePGSQL, ArpeOracle, ArpeNetezza, \
ArpeTeradata, ArpeDb2, ArpeInformix), the native drivers behind the `adbc_*` \
connection types of FastBCP and FastTransfer (for Informix, \
`adbc_informix`: FastBCP 1.9.0+, FastTransfer 1.3.0+).

## Tool Selection

Choose the right tool based on what the user wants to accomplish:

| Goal | Tool | Notes |
|------|------|-------|
| Export DB table/query to files (CSV, Parquet, JSON, etc.) | **FastBCP** | Outputs to local disk or cloud storage (S3, Azure, GCS, OneLake); reads SQL Server / Oracle RMAN backup files; 1.8.1+ reads passwords from secret stores; 1.9.0+ reads IBM Informix (`adbc_informix`) |
| Transfer data from one database to another | **FastTransfer** | Direct DB-to-DB, no intermediate files; 1.1+ can create the target table and read SQL Server / Oracle RMAN backup files; 1.2+ reads passwords from secret stores; 1.3+ loads from and into IBM Informix and reads the changes of a table from a backup |
| Pipeline from DB to a cloud lakehouse as Parquet | **LakeXpress** | Targets: Snowflake, Databricks, Fabric, BigQuery, Redshift, MotherDuck, Glue, DuckLake |
| Migrate schema + data across database platforms | **MigratorXpress** | Handles DDL translation, PK/FK/AK copy, and parallel data transfer |
| Read / bulk-load a database as Apache Arrow from code | **Arpe ADBC drivers** | Libraries, not CLIs: call `adbc_info`; no preview/execute step |

Important relationships:
- LakeXpress uses FastBCP internally for extraction — do NOT suggest both for the same task.
- MigratorXpress uses FastTransfer internally for data movement — do NOT suggest both for the same task.
- When the user's intent is unclear, call `arpe_quick_start` with a description of their use case.
- When the user asks "what changed in version X", call `arpe_release_notes` with the product name instead of guessing.

## Parallelism Methods

All tools support parallel extraction/transfer. Choose the method based on the \
source database and available key columns:

| Method | When to use | Key required? |
|--------|-------------|---------------|
| **Ntile** | Numeric key column with roughly uniform distribution | Yes (numeric) |
| **DataDriven** | Date column or non-uniformly distributed key; pre-computes partitions from distinct values | Yes (any type) |
| **PhysLoc** | SQL Server only; splits by physical page location | No |
| **Ctid** | PostgreSQL only; splits by physical tuple ID | No |
| **Rowid** | Oracle only; splits by physical ROWID | No |
| **RangeId** | Numeric key with known min/max range | Yes (numeric) |
| **Random** | No suitable key; approximate distribution via modulo | Yes (numeric) |
| **NZDataSlice** | Netezza only; uses native data slicing | No |
| **Timepartition** | FastBCP 0.30+, FastTransfer 0.18+; partitions by time column (FastTransfer key: tuple such as `(date_col,year,month)`) | Yes (datetime) |
| **DBPartition** | FastBCP 1.3+, FastTransfer 0.18+; one chunk per native table partition (SQL Server, PostgreSQL, Oracle, MySQL, Teradata; FastBCP 1.7+ and FastTransfer 1.0+ also Db2 for LUW through `adbc_db2`); needs schema + table | No |
| **Physical** | FastBCP 1.4+, FastTransfer 1.0+; physical row location, resolved to PhysLoc / Ctid / Rowid / NZDataSlice from the connection type (SQL Server, PostgreSQL, Oracle, Netezza only), and to Pages for the backup types `backup_mssql` / `backup_rman` (FastBCP 1.5+ / 1.6+, FastTransfer 1.1+); needs schema + table (not on Netezza in FastTransfer, where a query can also be added to filter the table; FastBCP backup types also take a query alone) | No |

Default recommendations:
- Numeric primary key exists → **Ntile**
- Date/timestamp key exists → **DataDriven**
- SQL Server, no key → **PhysLoc**
- PostgreSQL, no key → **Ctid**
- Oracle, no key → **Rowid**
- FastBCP 1.4+ and FastTransfer 1.0+: use **Physical** instead of PhysLoc / \
Ctid / Rowid / NZDataSlice, which are deprecated there (removed in 2.0). \
FastBCP < 1.4 and FastTransfer < 1.0 only know the engine-specific names.
- When unsure, call `{product}_info` with action='parallelism' for FastBCP/FastTransfer.

## --paralleldegree Convention

The `--paralleldegree` (or `degree`) parameter controls how many parallel \
threads are used:
- **0** = use all available CPU cores
- **Positive integer** (e.g. 8) = use exactly that many threads
- **Negative integer** (e.g. -2) = use cores / abs(value). On a 16-core \
machine, -2 means 8 threads; -4 means 4 threads. Useful to leave headroom \
for other processes.

## --merge Flag

The `--merge` flag controls whether parallel output files are merged:
- **merge=true**: Slower, but produces a single output file. Use when the \
downstream consumer expects one file.
- **merge=false** (default): Faster, produces N files (one per parallel \
thread). Better when the downstream system can import multiple files in \
parallel (e.g. Spark, Snowflake COPY INTO, bulk loaders).

Only csv, tsv, bson and binary outputs can be merged from FastBCP 1.8.1: \
`merge=true` with a `.parquet`, `.json` or `.xlsx` output stops the run (exit 1). \
Leave it false, and use method None to get a single file. A `.gz` output \
cannot be merged either.

## Arpe ADBC drivers

Native, licence-gated ADBC drivers (Linux x64, Windows x64) that speak each \
database's wire protocol directly (no ODBC or vendor client) and stream Apache \
Arrow both ways. Always use the commercial names below; load them by load name \
from any ADBC driver manager.

| Driver | Database | Load name | Latest | FastBCP type |
|--------|----------|-----------|--------|--------------|
| **ArpeMSSQL** | SQL Server, Azure SQL, Fabric | `arpemssql` | 0.8.11 | `adbc_mssql` |
| **ArpePGSQL** | PostgreSQL and compatibles | `arpepgsql` | 0.6.2 | `adbc_pgsql` |
| **ArpeOracle** | Oracle, Oracle Cloud ADB | `arpeoracle` | 0.5.6 | `adbc_oracle` |
| **ArpeNetezza** | IBM Netezza / Cloud NPS | `arpenz` | 0.4.2 | `adbc_netezza` |
| **ArpeTeradata** | Teradata | `arpeteradata` | 0.4.2 | `adbc_teradata` |
| **ArpeDb2** | IBM Db2 (LUW, Db2 for i) | `arpedb2` | 0.4.10 | `adbc_db2` |
| **ArpeInformix** | IBM Informix 12.10, 14.10, 15 | `arpeinformix` | 0.3.1 | `adbc_informix` |

Call `adbc_info` for \
URIs, install commands and licence setup, and `arpe_release_notes` with the \
load name for a driver's release history. Docs: https://adbc-drivers-docs.arpe.io/

## FastBCP ADBC connection types

FastBCP 1.x adds ADBC connection types that read through the Arpe ADBC \
drivers: `adbc_mssql` (ArpeMSSQL, 1.0+), `adbc_pgsql` (ArpePGSQL, 1.1+), \
`adbc_oracle` (ArpeOracle, 1.2+), `adbc_netezza` (ArpeNetezza, 1.3+), \
`adbc_teradata` (ArpeTeradata, 1.4+), `adbc_db2` (ArpeDb2, 1.7+, IBM Db2 \
with no IBM client) and `adbc_informix` (ArpeInformix, 1.9+, IBM Informix with \
no Informix client). They only write **Parquet** \
output; use the native type (`mssql`, `pgsql`, `oraodp`, `nzsql`, `teradata`) \
for CSV, JSON and the other formats. Parallelism methods follow the native type \
(Physical on SQL Server, PostgreSQL, Oracle and Netezza; no Physical on Teradata, \
Db2 or Informix). `adbc_db2` takes `host[:port]` (port 50000 by default) and requires the \
database name; it offers None, Random, DataDriven, RangeId, Ntile, Timepartition \
and DBPartition (range-partitioned Db2 for LUW tables). `adbc_informix` takes \
`host[:port]` of the DRDA listener (port 9089 by default) and requires the \
database name; it offers None, Random, DataDriven, RangeId, Ntile and \
Timepartition (DBPartition falls back to None with a warning). `adbc_teradata`, \
`adbc_db2` and `adbc_informix` refuse trusted authentication.

## FastBCP backup connection types

FastBCP reads tables straight from backups, without restoring them and \
without a database server: `backup_mssql` (1.5+, SQL Server `.bak` files: full, \
striped, differential from 1.6.7, encrypted or TDE from 1.6.6) and \
`backup_rman` (1.6+, Oracle RMAN backup sets: full, incremental from 1.6.8). \
`server` is the directory of the backup files and `database` names the files \
(names or patterns separated by `;`; `backup_rman` 1.6.8+ also paths and \
`**`). No login: `backup_mssql` takes the certificate's private key file in \
`user` (and its password) for encrypted backups; `backup_rman` takes no \
credentials. Parquet output only; parallel methods **None** and **Physical** \
(resolved to Pages) only, both with `schema` + `table` or with a `query` limited to \
`SELECT * | col1, col2, ... FROM [schema.]table` (`backup_rman`: \
`[[container.]owner.]table`). `backup_mssql` also reads a table at a point in \
time (1.8.1+, see "FastBCP 1.8 notes").

`backup_mssql` and the SQL Server transaction log (FastBCP 1.7.3 to 1.7.5):

- **Log backups** (1.7.5+): name the `.trn` files in `database` with the full \
backup they follow (and its differential): the table is read **as it is at the \
end of the last log backup**, as a `RESTORE` would give it. A pattern such as \
`*` also applies the `.trn` files it matches: `*.bak` reads without the log. \
`database` also takes paths and `**` (1.7.5+), as for `backup_rman`.
- **The log held in the `.bak` files** (1.7.5+): applied only with the \
environment variable `FASTBCP_APPLY_SOURCEDB_LOGS=true` (set it before running \
FastBCP; the MCP does not set environment variables). \
`adbc.arpemsbackup.restore_log=true` or `false` in `connect_string` (1.7.4+) \
wins over the `.trn` files and the variable.
- What cannot be replayed **fails the export, naming it**: a transaction still \
open at the end of the log (without accelerated database recovery), a \
`CREATE` / `DROP` / `ALTER` still open, a bulk load in the `BULK_LOGGED` \
recovery model, the log of a TDE database, a log backup `WITH ENCRYPTION` \
without its key.
- **The changes of a table** (1.7.3+), for an incremental load: \
`adbc.arpemsbackup.read_mode` = `changes`, `net_changes` or `deletes` in \
`connect_string`, with the directory and the files as driver options \
(`adbc.arpemsbackup.path=...;adbc.arpemsbackup.file="full.bak;log_1.trn"`) and \
`server` / `database` left empty; method **None**; never with the log applied. \
The rows start with `__action` (`I`, `U`, `D`), `__commit_lsn`, `__lsn` and \
`__commit_time`: keep the highest `__commit_lsn` for the next run. The table \
needs a primary key.

FastBCP 1.7+ accepts connection types, parallel methods and the other \
enumerated values in any case. Use the spellings listed in the tool schemas: \
the MCP always emits the canonical spelling, which FastBCP < 1.7 requires.

## FastBCP 1.8 notes

1.8.1 is the first release of the 1.8 series. It adds no command-line option; \
these are new values, environment variables and rules.

- **Secret references** (1.8.1+): `{secret:<store>:<path>}` or \
`{secret:<path>}` (default store `wincred` on Windows, `file` on Linux) as the \
whole `password`, as the whole value of any key of `connect_string`, or as the \
password of the user in a `uri=`. Stores: `env`, `wincred` (Windows only), \
`keepass` (`Group/Sub/Title` or `uuid:<UUID>`), `file` \
(`$CREDENTIALS_DIRECTORY`, else `/run/secrets`). Set the stores with the \
`Secrets` section of the settings file or `FASTBCP_SECRETS_STORE`, \
`FASTBCP_SECRETS_KEEPASS_FILE`, `FASTBCP_SECRETS_KEEPASS_KEY`, \
`FASTBCP_SECRETS_KEEPASS_PASSWORD` and `FASTBCP_SECRETS_FILE_DIR`. FastBCP \
reads the secret before it connects (exit 1 when it cannot) and logs only its \
name. A reference in `password` with a `connect_string` is refused. Cloud \
storage credentials do not take references. Prefer a reference to a plain \
password when the user has a secret store.
- **Point in time** (`backup_mssql`, 1.8.1+): end the query with \
`ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff])` (local time of the SQL Server) or \
`ASOF(lsn:<lsn>)`, and give the full backup with every log backup up to the \
point, with no gap: `SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)`. \
Without touching the query: `FASTBCP_BACKUP_RESTORE_POINT=ts:...` or \
`lsn:...` (1.8.1+ also `set:<id>` and `asof:<time>`, besides `latest` and \
`full`). Needs the FULL recovery model; not for the log of a TDE database, \
In-Memory OLTP tables or `backup_rman`. Refused with \
`adbc.arpemsbackup.restore_point` or `restore_log=false` in `connect_string`, \
and with `FASTBCP_APPLY_SOURCEDB_LOGS=false`.
- **TLS profiles** (`adbc_*`, 1.8.1+): `FASTBCP_SOURCE_STRICT_SECURITY` = \
`default`, `pqc`, `cnsa2` or `cnsa1`. A `tls_profile` in `connect_string` \
wins; when neither is set, `ARPEIO_ADBC_TLS_PROFILE` applies. With `pqc` or \
`cnsa2`, `adbc_mssql` uses strict encryption (TDS 8.0) with a verified \
certificate. On the other connection types the variable is ignored with a \
warning.
- **DataDriven folders** (1.8.1+): in the `<column>=<value>` folder names, \
characters such as `/ \\ : * ? " < > | = % #` and a trailing dot or space are \
percent-encoded (they could break the path before). Two values that would \
share a folder stop the run before the export.
- **YAML config** (`config_file`, 1.8.1+): an unknown or misplaced key stops \
the run with a suggestion.
- **GeoParquet**: `FASTBCP_GEOPARQUET_VERSION` = `1.1` (default) or `2.0`, \
`adbc_*` exports only.
- **Bundled drivers in 1.8.1**: ArpeMSSQL 0.8.10, ArpePGSQL 0.6.0, ArpeOracle \
0.5.4, ArpeNetezza 0.4.0, ArpeTeradata 0.4.4, ArpeDb2 0.4.9, ArpeMSBackup \
0.10.1, ArpeOraBackup 0.4.1. ArpePGSQL 0.6.0 refuses an unknown connection \
option; ArpeNetezza 0.4.0 checks the host name with `verify-full`.

## FastBCP 1.9 notes

1.9.0 follows 1.8.1 (1.8.2 was release candidates only). It adds no \
command-line option: `--connectiontype` gains the value `adbc_informix`.

- **IBM Informix** (`adbc_informix`, 1.9.0+): the embedded ArpeInformix ADBC \
driver (native DRDA, no Informix client) for both the metadata and the data \
steps; Informix 12.10, 14.10 and 15; Windows x64 and Linux x64. Parquet only. \
`server` is `host[:port]` of the DRDA listener (`drsoctcp` in `sqlhosts`, port \
9089 by default), not the SQLI one (9088 by convention); `database` is required \
(logged or not). `user` / `password` only, no trusted authentication. TLS is off \
by default and implicit, on a `drsocssl` listener of its own: \
`SSL Mode=verify-full;SSL Root Cert=/path/ca.pem` (or \
`adbc.arpeinformix.sslmode`) in `connect_string`; `FASTBCP_SOURCE_STRICT_SECURITY` \
applies, and a strict profile needs a `drsocssl` listener. Methods None, \
Random, DataDriven, RangeId, Ntile and Timepartition; Physical is refused, \
DBPartition falls back to None with a warning. The query may use \
`SELECT [SKIP n] [FIRST n | LIMIT n]` (with a parallel method the limit applies \
to each chunk); `FOR READ ONLY` / `FOR UPDATE` are refused. A query reading an \
`INTERVAL` next to a `CLOB`, `BLOB`, `JSON` or `BSON` column gets whole \
intervals, but the server may run it twice. Example: `FastBCP -C adbc_informix \
-S ifxhost:9089 -I stores -U informix -X <pw> -s informix -T orders \
-o orders.parquet -D /out -m RangeId -c o_orderkey -p 8`.
- **`odbc` on an Informix server** (1.9.0+): when the ODBC driver reports an \
Informix DBMS (IBM's Db2 ODBC/CLI driver reports `IDS/...`), FastBCP parses the \
query with its Informix dialect (`SELECT FIRST` / `SKIP` / `LIMIT`), writes \
Informix SQL for the parallel methods (Random and Ntile failed before), adds \
`Patch2=15` to the connection string with IBM's driver (else DECIMAL and MONEY \
values are read multiplied by 10^scale on a Windows whose decimal separator is \
`,`), and writes the table name unquoted. Every `odbc` source still writes \
`DATE` as Parquet `TIMESTAMP`. Recommend `adbc_informix` for Informix: no \
client, and about 4x faster than ODBC in a local benchmark.
- **Random and RangeId** (1.9.0+): the key must be an integer column or \
expression; rows with a NULL key go to the first chunk, and Random keeps rows \
with a negative key (both were lost before, with no error); a key with a \
fractional part is warned about. Random works on SAP HANA and Ntile on MySQL \
(both failed before). Oracle: a query with a table alias works; Physical \
(Rowid) reads subpartitioned, index-organized and clustered tables and empty \
tables without extent.
- **SAP HANA decimals** (1.9.0+): `SMALLDECIMAL` and `DECIMAL` without precision \
keep their decimals, as Parquet `decimal(38,18)` (they were written as whole \
numbers); more than about 20 digits before the point fails the export, digits \
past the 18th decimal place are lost. A true `DECIMAL(p,0)` keeps its type.
- **`backup_mssql` log events** (ArpeMSBackup 0.13.0): \
`SELECT * FROM arpemsbackup.log_events` gives one row per event read from the \
log (DELETE, TRUNCATE, ...). From 1.9.0 the events are streamed, read with \
`.trn` files in `database` too, and filtered by a `WHERE` applied in the driver \
(the only backup query with one): `commit_time` (`=`, `>`, `>=`, `<`, `<=`, \
`BETWEEN 'a' AND 'b'`), `action`, `schema_name`, `table_name`, `object_id` \
(`=` or `IN`), joined by `AND`; any other `WHERE` is refused. \
`arpemsbackup.log_events_summary` (1.9.0+) counts them by time bucket \
(`adbc.arpemsbackup.events_bucket_seconds`, 60 by default), action and table. \
Log backups of a TDE database taken `WITH COMPRESSION` are read with the \
certificate's private key, and log backups `WITH ENCRYPTION` are read.
- **Security**: a crafted `config_file` YAML is refused with an error (it \
crashed the process before); one shared OpenSSL 3.5.10 for the Arpe drivers.
- **Bundled drivers in 1.9.0**: ArpeMSSQL 0.8.11, ArpePGSQL 0.6.2, ArpeOracle \
0.5.5, ArpeNetezza 0.4.2, ArpeDb2 0.4.10, ArpeInformix 0.3.1, ArpeTeradata \
0.4.5, ArpeMSBackup 0.13.0, ArpeOraBackup 0.4.2.
- **Open in 1.9.0**: a parallel method that rewrites the query drops Oracle \
`CONNECT BY` / `START WITH`, Teradata `QUALIFY` and `WINDOW` (different rows, \
or a failure for `WINDOW`; method None is not affected).

## LakeXpress 0.4.0+ notes

- The metadata-database subcommand was renamed from `logdb` to `lxdb` (e.g. \
`lxdb init`, `lxdb drop`, `lxdb release-locks`). Legacy `logdb_*` command \
types are still accepted by `lakexpress_preview_command` and route to the \
new `lxdb` subcommands automatically.
- The auth-id flag was renamed from `--log_db_auth_id` to `--lxdb_auth_id`. \
The MCP emits the new flag for all commands regardless of which legacy \
alias was requested.
- **Teradata** is a supported source database as of 0.4.0.
- **Amazon Redshift** is a supported publish target as of 0.4.0. Use \
`--publish_method internal` for COPY into Redshift tables, or `external` \
for Spectrum-style external tables sitting on S3.

## LakeXpress 0.6 notes

- **A license file is required** from 0.6.0, also for the free 30-day trial: \
without one every command except `--help` and `--version` exits 13. LakeXpress \
reads it from `LAKEXPRESS_LICENSE`, `--license` (text), `--license_file` (path), \
`~/.lakexpress/license.lic`, `%APPDATA%\\LakeXpress\\license.lic` or \
`./license.lic`. Pass a path with `license_file`, not `license`. The same file \
licenses the FastBCP bundled in `engine/` (1.6.8 in LakeXpress 0.6.5 to 0.6.11, \
1.7.1 in 0.6.12 to 0.7.0, 1.8.1 from 0.7.1).
- **Exit codes** (0.6.2+): 40 some tables failed (resume), 41 every table \
failed, 44 no table matched, 45 no run to publish (and, from 0.7.0, no run to \
resume: it was 1), 46 publishing \
failed, 47 export and publishing both had failures, 34 FastBCP older than 1.4.0. \
From 0.6.8, 43 when the export job of a table cannot be created. Before 0.6.9, \
a run of more than 100 tables with `n_jobs` above 1 exports every table but \
reports those beyond 100 as failed and exits 40: upgrade to 0.6.9. From 0.6.14, \
48 when every export succeeded but the CDM metadata (`generate_metadata`) is \
incomplete (it was 0). 0.6.11 to 0.6.14 fail every `DataDriven` or \
`Timepartition` export with exit 41 ("The files written for ... are in N \
folders") although FastBCP wrote the files: use 0.6.15+ for these methods.
- **ADBC extraction** (0.6.3+) is the default for SQL Server, PostgreSQL and \
Teradata sources; Oracle uses it only on request. It is set in the credentials \
file, not on the command line: `"use_adbc": true` or `false` next to `ds_type` \
of the source entry. Some Parquet types differ between ADBC and the native driver.
- **Oracle to Snowflake** (0.6.5+): set `"use_adbc": true` on the source, and \
use `unbounded_number_type` on `config_create` for `NUMBER` columns without \
precision: `decimal` (default, `NUMBER(38,18)`, rounded beyond 18 decimal \
places), `varchar` (every digit kept) or `decimal_strict` (the export fails on a \
value that does not fit; needs ADBC).
- **IBM Db2 for LUW and IBM Netezza sources** (0.6.14+): set in the \
credentials file with `"ds_type": "db2"` or `"netezza"`, `"auth_mode": \
"classic"`, `server`, `database`, `username`, `password` (`port` 50000 / \
5480 by default, TLS with `sslmode` and `sslrootcert`). The preview cannot \
see the source type: call `lakexpress_info` with `action="workflow"` and \
`source_type` `db2` or `netezza`. LakeXpress reads the catalog through the \
ADBC driver embedded in its binary, so the licence needs the ADBC driver \
block (exit 13 without it). Db2 is exported through `adbc_db2` only \
(`"use_adbc": false` exits 10; FastBCP 1.7.0+, exit 34 with an older one), \
on one stream unless `fastbcp_table_config` sets a key-based method; Db2 for \
i and z/OS are not supported. Netezza is exported through `adbc_netezza`, or \
`nzsql` with `"use_adbc": false`; a large table is split by data slice \
(`Physical`, one file per slice). LakeXpress has not yet been run against a \
Netezza server.
- **Physical method** (0.6.16+): LakeXpress sends `--method Physical` to \
FastBCP, never `Ctid`, `Rowid` or `Physloc`; FastBCP resolves it to the \
locator of the source (`Physical (Ctid)` in its log). Up to 0.6.15 it sent \
the engine-specific name. In `fastbcp_table_config`, set `Physical` from \
0.6.14 and `Ctid`, `Rowid` or `Physloc` on older versions, which stored \
the method FastBCP prints (`Physical (Ctid)`), which a re-run of the \
job passes back and FastBCP refuses. The older names are still accepted \
(sent as `Physical` from 0.6.16). In 0.6.16 a physical method on a source without a \
row locator (MySQL, MariaDB, SAP HANA, Teradata, Db2) is replaced by `None` \
with a warning.
- **Parallel degree** (0.6.16+): `fastbcp_p` 0 uses every core of the \
machine and -N the cores divided by N; earlier versions run any value below \
2 on one stream. The range is -1023 to 1023 (exit 2 on the command line, 10 \
in a YAML config, outside it). With `n_jobs` above 1, 0 or below can ask \
for more streams than there are cores.
- **Compression** (0.6.16+): `Lz4Raw` is the Parquet `LZ4_RAW` codec. `Lz4` \
is the older, deprecated framing, which DuckDB refuses to read: use \
`Lz4Raw`, `Zstd` or `Snappy` for MotherDuck and DuckLake.
- **`log_level` DEBUG** (0.6.16+) also runs FastBCP at Debug level, which \
prints the queries it sends to the source.
- **Storage rights** (0.6.11+): after the export of a table LakeXpress lists \
its folder and deletes the files an earlier export left there, so the \
storage credentials need the list and delete rights (`s3:ListBucket`, \
`s3:DeleteObject`; on GCS `Storage Object User`, not `Storage Object \
Creator`). Without them the table fails ("Could not list the folder", \
"Could not delete").
- **Incremental folder layout** (0.6.10+): an incremental table is written \
to `<sub_path>/<schema>/<table>/<run folder>/` (the run folder was above the \
schema folder). Files already exported are not moved. A Snowflake \
`external` `append` table created by 0.6.8 or 0.6.9 cannot take a run of the \
new layout: reset the watermark of the table and run the sync again.
- **MotherDuck partition folders** (0.6.16): before it, a view or table over \
a `DataDriven` or `Timepartition` export failed with "No files found".
- **Oracle source, large tables**: a table above `large_table_threshold` is \
split with `Rowid` (sent as `Physical` from 0.6.16), which needs `SELECT_CATALOG_ROLE` on the source user: \
FastBCP reads the extents of the table from `DBA_EXTENTS`, `DBA_SEGMENTS` and \
`DBA_OBJECTS` to build the `ROWID` ranges (`SELECT` on these three views is \
enough). Without it the table fails with "The user must have \
SELECT_CATALOG_ROLE" (`ORA-00942`). To do without the role, set \
`fastbcp_table_config` to `SCHEMA.TABLE:None::1` or to a key-based method. \
Tables below the threshold and syncs with `fastbcp_p` 1 do not need the role. \
Up to 0.6.8 an incremental table is read by a single thread unless a key-based \
method is set, and does not need the role; 0.6.9+ splits it with `Rowid` like \
a full export, so an incremental sync that worked without the role fails on \
its large tables after the upgrade: grant the role or set `None::1` first.
- **Large incremental tables** (0.6.9+): a table above \
`large_table_threshold` set with `incremental_table` is split between the \
`fastbcp_p` threads like a full export (`Ctid` on PostgreSQL, `Physloc` on \
SQL Server, `Rowid` on Oracle, `Physical` from 0.6.16), for the baseline and \
for the increments. Up \
to 0.6.8 it is read by a single thread unless a key-based method is set. A \
run of such a table holds one file per thread, and some can be empty. Set \
`fastbcp_table_config` to `SCHEMA.TABLE:None::1` to keep a single thread for \
a table.
- **Snowflake time zone** (0.6.6+): every Snowflake session is opened with \
`TIMEZONE = 'UTC'`, so timestamps without a time zone keep the source wall \
clock. Tables loaded by an earlier version keep their shifted values until \
they are published again.
- **Incremental with a publish target** (0.6.8+): the watermark of a table \
moves when the table is published, not when it is exported, so a run that \
was exported but not published is read again from the source. With \
`sync[export]` then `sync[publish]`, two exports with no publish in between \
overlap: publish the latest run, as `sync[publish]` does by default. \
Use 0.6.8+ for incremental `append`, `upsert` or `delete_insert` into Snowflake.

## LakeXpress 0.7 notes

- **Per-table publish on Snowflake** (0.7.0+): `sync` publishes each table as \
soon as its export completes, and moves its watermark right after. \
`publish_n_jobs` on `config_create` (1 to 256, default `n_jobs`) sets how many \
tables are published at the same time. `sync[export]`, `sync[publish]`, `run` \
and the other targets keep the two steps.
- **Row groups** (0.7.0+): `parquet_row_group_size` on `config_create` (1 to \
100000000 rows), saved with the sync. Without it an exported `FASTBCP_RGSIZE` \
applies, or else the FastBCP default. On a LakeXpress database created before \
0.7.0 the first use of either option fails and prints the `ALTER TABLE` \
statement to run; everything else works without it.
- **Resume after a crash** (0.7.0+): a run whose process was killed stays \
marked running, and `sync`, with or without `resume`, exits 1 and prints the \
command to take it over. That is `resume` with `force` on `sync`: use it only \
once the user confirms that no other process is running the sync. The \
unfinished exports run again, and tables already published are left out. \
`force` without `resume` exits 10. `resume` with nothing to resume or an \
unknown `run_id` exits 45 (1 before). Do not run `cleanup` on a run to resume: \
it deletes its exports.
- **Exit codes of `sync` with a publish target** (0.7.0+): with 40 (some \
tables failed) the exported tables of the run are published and their \
watermarks move; `resume` finishes the others. It is 47 when a publish failed \
too. On Snowflake, 46 also means that the publish could not be set up: the \
tables are exported, none is published.
- **Incremental tables on Redshift, Databricks and Fabric Warehouse** (0.7.0+): \
each run adds its rows. Before 0.7.0 the table held only the rows of its last \
run, so do not publish incremental tables there with an older version. A \
Databricks external table still shows the last run only. A Redshift external \
table reads the whole folder of the table: after a watermark reset, delete the \
folders of the earlier baseline, or the publish is refused.
- **Partition-level sync** (0.7.1+): `incremental_partition_config` on \
`config_create` keeps one watermark per value of a column, for tables that hold \
many tags (historian `History` tables). A new tag gets its first load while the \
others go on. SQL Server source only; publish to Snowflake only, or files only \
(exit 10 otherwise). `incremental_partition_tz_value` must match the times in \
the watermark column: ask the user. Late, changed or deleted rows are seen only \
by a reload: `sync_reset_partition`, then `sync`. After the Snowflake table was \
dropped, reload with `all_partitions`. One sync per Snowflake table and per \
`sub_path`. To S3, `fastbcp_p` 4 was 2.7 times faster than 1 with 250 tags; to a \
local disk with many small tags keep 1. After a kill, check that no LakeXpress \
or FastBCP process is left before `resume` with `force` and the `run_id`.
- **Oracle `ORA_ROWSCN`** (0.7.1+): the upper bound of an incremental table on \
`ORA_ROWSCN` is the current SCN, read once per run, instead of \
`MAX(ORA_ROWSCN)`, which scans the table. The source user needs `SELECT` on \
`SYS.V_$DATABASE` (or `SELECT_CATALOG_ROLE`) or `EXECUTE` on \
`SYS.DBMS_FLASHBACK`; without either the run logs a WARNING and keeps the \
scan. The watermark moves on every run. Without `ROWDEPENDENCIES` on the table, \
`ORA_ROWSCN` is kept per block and unchanged rows come again: use `upsert` or \
`delete_insert`, not `append`.
- **Bundled FastBCP 1.8.1** (0.7.1+; 1.7.1 in 0.7.0): no option of LakeXpress \
changes. LakeXpress always passes `--merge false`, so the new merge rule does \
not concern it. The folders of a table set to `DataDriven` can get \
percent-encoded names.

## MigratorXpress 0.8 and FastTransfer 0.18.2 notes

- **A license file is required** from MigratorXpress 0.8.0, also for the free \
30-day trial: without one every command except `--help` and `--version` exits \
13. It is read from `MIGRATORXPRESS_LICENSE`, `--license` (text), \
`--license_file` (path), `~/.migratorxpress/license.lic`, \
`%APPDATA%\\MigratorXpress\\license.lic` or `./license.lic`. A license issued \
from 2026-10-26 also licenses the FastTransfer bundled in `engine/` (0.18.1 in \
MigratorXpress 0.8.0 to 0.8.2), so `fasttransfer_dir_path` can be omitted.
- **FastTransfer 0.18.2+ has no trial mode**: without a license it exits 99. It \
reads `--license` (`license_path`), else `FastTransfer.lic` in the current \
directory, then next to the binary.
- **`with_xid`** (MigratorXpress 0.8.0+): Oracle and Netezza tables are now \
always transferred. `with_xid=true` skips a table whose max `ROWID` / \
`CREATEXID` is unchanged since the last run and whose target holds rows. \
`without_xid` is deprecated and ignored from 0.8.0.
- **Diff** (0.8.2+): a table that could not be compared fails the `diff` step, \
and the run exits 40 or 41. A table that merely differs does not fail the run.

## FastTransfer 1.0 notes

- **ADBC connection types** (1.0+): `adbc_mssql`, `adbc_pgsql`, `adbc_oracle`, \
`adbc_netezza`, `adbc_db2` (Db2 for LUW) and `adbc_teradata` are source and \
target types backed by the Arpe ADBC drivers bundled in FastTransfer \
(ArpeMSSQL 0.8.2, ArpePGSQL 0.5.4, ArpeOracle 0.4.7, ArpeNetezza 0.3.11, \
ArpeDb2 0.4.2, ArpeTeradata 0.3.8 in 1.0.0). ADBC is needed on both ends: an \
`adbc_*` source with an `adbc_*` target, never mixed with a native type (the \
run is refused before anything is truncated); from 1.4 one of the two can be \
DuckDB. Windows x64 and Linux x64 only. \
So Db2 is a target only from an `adbc_*` source, Db2 to a native-only target \
(MySQL...) goes through `odbc`, and before 1.4 file imports (`duckdbstream`) \
use a native target.
- **When to use them**: when the user asks for ADBC, when Db2 is one end and \
the other end is one of the six engines, or when the table is known to hit a \
limitation of the native pair (below, e.g. the column types named there). \
Otherwise keep the native types, and when both ends are ADBC engines and the \
native pair has a limitation, mention it and the `adbc_*` alternative, which \
needs the ADBC driver block in the license.
- **ADBC rules**: the license file must also hold the ARPE ADBC DRIVER block \
(exit code 99 without it); the target table must exist (unless `load_mode` \
is `Create`, 1.1+), and the target schema \
and table are matched in their exact stored case (`ORDERS` on Oracle, Db2 and \
Teradata; `orders` on PostgreSQL); `use_work_tables` is refused and \
`batch_size` has no effect; trusted authentication is not available on \
Netezza; a `connect_string` is in the driver's vocabulary (`uri=...`), not \
ADO.NET keywords. Time zone offsets arrive as the same instant in UTC.
- **Physical** (1.0+) replaces Ctid / Rowid / Physloc / NZDataSlice, which log \
a deprecation warning. On SQL Server it now requires schema and table (a query \
alone is refused; a query next to them filters the table) and should only be \
used on data that is not being written. Through an `odbc` source to SQL Server \
only the deprecated `Physloc` works.
- **`use_work_tables`**: before 1.0, with an `msbulk` or `pgcopy` target, the \
merge fails, nothing is loaded and the exit code is still 0. Do not use it \
there. From 1.0 a failed merge fails the run.
- **Ntile / DataDriven**: before 1.0, `Ntile` on a date or timestamp key and \
`Ntile` / `DataDriven` on a key holding NULLs left rows out without an error; \
fixed in 1.0. `RangeId` and `Random` never transfer the rows whose key is NULL.
- **Known limitations in 1.0**: a native `pgcopy` target fed from a source \
that is not `pgcopy` writes some values wrong without an error (fractional \
seconds of `time` / `timestamp`, `timestamptz` shifted, `bytea` as text; the \
fractional seconds and `bytea` are fixed in 1.1, not the time zone shift): use \
`pgcopy` to `pgcopy` or `adbc_*` on both ends for such columns. A native \
PostgreSQL source into `orabulk` fails on a `date` column: use `adbc_pgsql` \
to `adbc_oracle`. An Oracle `--query` with `FROM t PARTITION (P1)` now fails \
at parse time: filter on the partition key instead.
- **Exit codes**: 99 = no or invalid license (or no ADBC driver block for an \
`adbc_*` run), 100 = license expired.

## FastTransfer 1.1 notes

- **`load_mode` Create** (1.1+): creates the target table from the source \
(table, query or files) when it does not exist, then loads it; when it exists \
under the name exactly as typed it is truncated and loaded, its structure \
kept; a table that exists only in another case is an error. The created table \
has the source's column names and order, every column nullable, no key, index \
or constraint; the target schema must exist. `Replace` is an alias of `Create` \
(before 1.1 it behaved like `Append`). Use `Truncate` or `Append` when the \
table is known to exist, `Create` when it may not. Not tested yet with \
ClickHouse, Netezza or SAP HANA, with Teradata as a target, or with a backup \
source.
- **`infer_data_type`** (`--inferdatatype`, only with `Create`; ignored with a \
warning otherwise): `fast` (default) uses the source metadata, no row is read, \
and a text column with no declared length gets 256 characters; `allvarchar` \
creates every column as text (not from a generic `odbc` / `oledb` source); \
`best` profiles Oracle sources and files read through DuckDB to find the \
strictest type holding every value (the `fast` types for the other sources), \
and a row that does not fit later fails the load. Between two ends of the \
same engine the source types are copied unchanged, except with `allvarchar`. \
`allvarchar` and `best` rewrite the source query: with `Physical`, give schema \
and table rather than a query. Environment variables, set before the run: \
`FASTTRANSFER_INFER_DEFAULT_STRING_MAXSIZE` (default 256, or `max`), \
`FASTTRANSFER_INFER_STRING_MARGIN` (characters, or a factor `2x` to `10x`, for \
`best`), `FASTTRANSFER_INFER_SAMPLE_PERCENT` (above 0 up to 100, for `best`).
- **Backup sources** (1.1+): `backup_mssql` (SQL Server `.bak`: full and \
differential, compressed, striped, encrypted or TDE ones included) and \
`backup_rman` (Oracle RMAN backup sets: full, level 0, incremental level 1 to \
4) are read without restoring them and without a database. The target must be \
an `adbc_*` type; Windows x64 and Linux x64 only. `server` is the directory of \
the backup files and `database` their names or patterns separated by `;` \
(`backup_mssql`: the full backup, its differentials and every stripe; \
`backup_rman`: `*`, `?`, `**` and directories, e.g. `l0;l1/**`). No login: for \
an encrypted `backup_mssql` backup, `user` is the certificate's private key \
file and `password` its password. Source: `schema` + `table`, or a `query` \
limited to `SELECT * | col [, col...] FROM [schema.]table` (`backup_mssql` \
also `TOP n`), no WHERE, no join. Parallel methods **None** and **Physical** \
(resolved to Pages) only. The latest version the files hold is read, and a \
backup that cannot be used stops the run with the target untouched; \
`FASTTRANSFER_BACKUP_RESTORE_MODE=best_effort` reads the newest usable \
version, `FASTTRANSFER_BACKUP_RESTORE_POINT=full` the last full (or level 0) \
backup only. The first read indexes each backup (minutes on a large \
compressed one); `FASTTRANSFER_INDEX_DIR` sets the index directory. Driver \
options (`adbc.arpemsbackup.*`, `adbc.arpeorabackup.*`) go in a \
`connect_string`, given instead of `server` / `user` / `password`. Unlike \
FastBCP, the output is a database table, not Parquet files.
- **Bundled drivers in 1.1.0**: ArpeMSSQL 0.8.4, ArpePGSQL 0.5.6, ArpeOracle \
0.4.8, ArpeNetezza 0.3.12, ArpeDb2 0.4.3, ArpeTeradata 0.3.8, ArpeMSBackup \
0.4.1, ArpeOraBackup 0.3.1.
- **TLS on `adbc_pgsql` / `adbc_netezza`** (1.1+): both negotiate TLS by \
default, which fails against a server without TLS. The \
`FASTTRANSFER_ADBC_SSLMODE` environment variable (`disable`, `prefer`, \
`require`, `verify-ca`, `verify-full`) sets the driver's `sslmode` on both \
ends; an `sslmode` already in a `connect_string` wins; any other value stops \
the run. It does not apply to `adbc_mssql` or `adbc_oracle`.
- **SQL Server `server`** (`mssql`, `msbulk`, `msoledbsql`, `oledb` with a SQL \
Server provider, `adbc_mssql`): `host`, `host:port`, `host,port`, \
`host\\INSTANCE` or `host\\INSTANCE,port`. From 1.1 `host:port` works with the \
native types too (before, write `host,port`), and the `tcp:` prefix and \
`host\\INSTANCE:port` are refused before any connection.
- **Fixed in 1.1**: `Ntile` on an Oracle or MySQL source (it failed with a \
query and split the rows wrongly with a table: use another method before \
1.1); a query with `QUALIFY`, a named `WINDOW` or `CONNECT BY` lost that \
clause under a parallel method; an `adbc_db2` target now commits every 50,000 \
rows on each stream of a parallel load.

## FastTransfer 1.2 notes

Some of these features came in 1.1.x releases: the version is given for each.

- **Secret references** (1.2+): `password` can be `{secret:<store>:<path>}` \
or `{secret:<path>}` (default store `wincred` on Windows, `file` on Linux) \
instead of the password, as its whole value. Stores: `env` (an environment \
variable of the FastTransfer process), `wincred` (a generic credential of the \
Windows Credential Manager, Windows only), `keepass` (an entry \
`Group/Sub/Title` or `uuid:<UUID>` of a KeePass 2 database, read by \
FastTransfer itself) and `file` (a file of `$CREDENTIALS_DIRECTORY`, else \
`/run/secrets`: systemd credentials, Docker and Kubernetes secrets). In a \
`connect_string` a reference is the whole value of any key \
(`Password={secret:...}`), or the password of the user in a `uri=`. A \
reference in `password` is refused when the same side has a \
`connect_string`. FastTransfer reads the secrets before connecting (one that \
cannot be read stops the run) and logs `secret <store>:<path>`, never the \
value; the preview shows a reference unmasked. Settings: the `Secrets` section \
of the settings file, or `FASTTRANSFER_SECRETS_STORE`, \
`FASTTRANSFER_SECRETS_KEEPASS_FILE`, `FASTTRANSFER_SECRETS_KEEPASS_KEY`, \
`FASTTRANSFER_SECRETS_KEEPASS_PASSWORD` and `FASTTRANSFER_SECRETS_FILE_DIR` \
(set before the run; the MCP does not set environment variables). In \
PowerShell write a reference between single quotes. The Oracle native types \
(`oraodp`, `orabulk`, `oradirect`) cannot take a secret holding both `'` and \
`"`. Before 1.2 a reference is taken literally as the password. Prefer a \
reference to a plain password when the user names a vault or a secret store.
- **Log backups applied** (`backup_mssql`, 1.1.6+): `.trn` files given with \
the full (and differential) backups in `database` (or \
`adbc.arpemsbackup.file`) are applied: the table is read as of the end of the \
last one. Before 1.1.6 they were ignored without a word and the table was \
read as in the full and differential backups. \
`adbc.arpemsbackup.restore_log=false` in `connect_string` reads the full and \
differential backups alone.
- **A table at a point in time** (`backup_mssql`, 1.1.6+): end the query with \
`ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff])` (local time of the SQL Server) or \
`ASOF(lsn:<lsn>)`: the table as `RESTORE ... STOPAT` would leave it, the \
transactions still open at that point undone; every `Physical` stream and the \
table created by `Create` read the same point. Without a query: \
`FASTTRANSFER_BACKUP_RESTORE_POINT=ts:...` or `lsn:...` (from 1.1.6 the \
variable also takes `set:<id>` and `asof:<time>`, besides `latest` and \
`full`). Needs the FULL recovery model, the full (or differential) backup and \
every log backup from it up to the point with no gap, and the certificate of \
log backups taken `WITH ENCRYPTION`; no Change Data Capture. Not supported: \
In-Memory OLTP tables, and `backup_rman` (log backups of a TDE database: \
see the 1.3 notes). `ASOF` \
with `adbc.arpemsbackup.restore_point` in `connect_string` is refused (one \
point per read).
- **TLS profiles** (`adbc_*`, 1.1.6+): `FASTTRANSFER_SOURCE_STRICT_SECURITY` \
/ `FASTTRANSFER_TARGET_STRICT_SECURITY` = `default`, `pqc` (TLS 1.3, hybrid \
post-quantum ML-KEM only), `cnsa2` (TLS 1.3, ML-KEM-1024, AES-256) or `cnsa1` \
(TLS 1.2+, P-384, AES-256-GCM); a strict profile fails the connection instead \
of falling back, any other value stops the run. A profile in the \
`connect_string` (`tls_profile=`, `TLS Profile=`, `TlsProfile=`, \
`adbc.<driver>.tls_profile=`, or `?tls_profile=` in the `uri=`) wins; neither \
set, the host-wide `ARPEIO_ADBC_TLS_PROFILE` applies. Only `adbc_mssql` \
(`pqc` / `cnsa2`, TDS 8.0 strict encryption, SQL Server 2022+) verifies the \
server certificate: elsewhere a profile restricts the algorithms only, so add \
a verifying mode such as `FASTTRANSFER_ADBC_SSLMODE=verify-full`. Set on a \
native type, the variable is ignored with a warning.
- **Also**: `Create` from a `backup_mssql` source gives the target table the \
column types declared in the backup (1.1.4+; generic types before). Column \
names beyond the Basic Multilingual Plane (emoji) are matched by `map_method` \
`Name` on `adbc_mssql` targets (1.2+). Password masking in the logs hardened \
(1.2+).
- **Bundled drivers in 1.2.0**: ArpeMSSQL 0.8.10, ArpePGSQL 0.5.11, \
ArpeOracle 0.5.3, ArpeNetezza 0.3.16, ArpeDb2 0.4.8, ArpeTeradata 0.4.3, \
ArpeMSBackup 0.10.0, ArpeOraBackup 0.4.1.

## FastTransfer 1.3 notes

- **IBM Informix** (`adbc_informix`, source and target, ArpeInformix, no \
Informix client): ADBC on both ends, Windows x64 and Linux x64. `server` is \
`host[:port]` of the DRDA listener (port 9089 by default, `drsocssl` with TLS; \
not the SQLI port), `database` is required, user and password (no trusted \
authentication). Methods None, Random, RangeId, Ntile, DataDriven and \
Timepartition; DBPartition is not available and Physical is refused. A \
parallel load commits every 10,000 rows per stream and is faster into a \
round-robin fragmented table. A database created without `MODE ANSI` cuts too \
long strings without an error. `query` is parsed by FastTransfer, which does \
not know Informix-only syntax (`1 UNITS DAY`): read a view.
- **Changes of a table** (`backup_mssql`, `backup_rman`): \
`SELECT ... FROM table CHANGES(FROMLSN:<lsn>, TOLSN:<lsn>, MODE:net)` \
(`FROMSCN` / `TOSCN` for RMAN), every key optional, `MODE` `all` (default), \
`net` or `deletes_only`; the commits above the first bound up to the second, \
technical columns first. It needs the log backups (`.trn` files with the full \
backup; RMAN archived log backups, with supplemental logging of all columns for \
updates). On SQL Server the table needs a primary key, and `all` / `net` need \
Change Data Capture or replication on a rowstore table. Not with `ASOF(...)`, \
nor with `adbc.<driver>.changes` in the `connect_string`.
- **Query of a backup**: checked before the backup is opened: `SELECT [TOP n] * \
| columns FROM table [ASOF(...) | CHANGES(...)] [WHERE filters]` (`ASOF`: \
`backup_mssql` only). `WHERE` filters only what the driver can (technical \
columns of the changes, views of log events), not the columns of a table.
- **Secrets**: stores `bao` (`{secret:bao:mount/path}`, `#field`; OpenBao or \
HashiCorp Vault KV version 2, token from `FASTTRANSFER_SECRETS_BAO_TOKEN`, \
`BAO_TOKEN`, `VAULT_TOKEN` or `~/.vault-token`) and `keyring` \
(`{secret:keyring:service/account}`, Windows only); `#UserName` or another \
field after a KeePass path (taken after the last `#`).
- **Also from the 1.2 releases**: log backups given as paths or URLs in `uri=` \
or `adbc.arpemsbackup.path` are applied (1.2.4+; ignored before); log backups \
of a TDE database are read (compressed from 1.2.2, uncompressed from 1.3); \
several certificate keys for an encrypted backup, separated by `;` (1.2.3+).
- **Bundled drivers in 1.3.0**: ArpeMSSQL 0.8.12, ArpePGSQL 0.6.3, \
ArpeOracle 0.5.7, ArpeNetezza 0.4.3, ArpeDb2 0.4.11, ArpeTeradata 0.4.6, \
ArpeInformix 0.3.1, ArpeMSBackup 1.0.0, ArpeOraBackup 0.6.0.
- **Known limitations of 1.3.0**: `Create` from a Db2 query without a user \
temporary tablespace makes a `DATE` column `TIMESTAMP`; a parallel `orabulk` \
load into a non-partitioned table can fail with ORA-00054.

## FastTransfer 1.4 notes

- **DuckDB 2.0**, with the `adbc_*` and backup types: `adbc_*`, `backup_mssql` and \
`backup_rman` load `duckdb`, and `duckdb` / `duckdbstream` (CSV, Parquet, JSON \
files included) load every `adbc_*` target, Db2 and Informix included. Faster \
than the native types; the license needs the ADBC driver block.
- **DuckDB or files to a `.duckdb` file**: one statement run by DuckDB; the \
parallel method, degree and work tables are not used.
- **Remote DuckDB** (Quack): `server` = `quack:<host>[:<port>]` (port 9494 by \
default), `password` = the token of `quack_serve`. Nothing is downloaded. Windows \
x64 and Linux x64; same DuckDB version on the server; no `use_work_tables`.
- **Teradata target** (`teradata`, `adbc_teradata`): loaded through staging tables, \
several times faster. A parallel load creates and drops tables `FT_staging_...` in \
the target database, or uses volatile tables when it cannot; otherwise volatile \
tables. `FASTTRANSFER_TERADATA_STAGING_TABLE` (`none`, `volatile`, `permanent`) \
chooses. Duplicate rows that a `SET` table drops end the run in error.
- **SAP HANA target** (`hanabulk`): `batch_size` is 2000 by default and can be left \
out. Before 1.4 always set it (2000 to 5000): with the default the load seems to \
hang, and a DuckDB source is refused.
- **Behaviour changes**: a new `.duckdb` file cannot be opened by DuckDB 1.x \
unless `FASTTRANSFER_DUCKDB_STORAGE_VERSION` is `1.0` to `1.5`; a `.duckdb` source \
is read-only (`ACCESS_MODE=READ_WRITE` in the `connect_string` to write); a \
refused row stops a `duckdb` target (1.3 lost it with exit code 0); a \
`TIMESTAMPTZ` from DuckDB is loaded in UTC; a `DECIMAL` above 28 digits from \
DuckDB or SAP HANA stops `pgsql`, `hanabulk`, `nzbulk` and `teradata` (use `pgcopy` or \
`adbc_*`); `FastTransfer_Settings.json` next to the executable is read.
- **Fixed**: `Create` from a Db2 query without a user temporary tablespace; \
`oradirect` with a `TIMESTAMP` column; a `DECIMAL` above 28 digits from SAP HANA, \
rounded without an error; `Create` from SAP HANA, which added a `$rowid$` column.
- **Bundled drivers in 1.4.0**: those of 1.3.0.

## FastTransfer 1.5 notes

- **`load_mode` Merge** (upsert, 1.5+): the source rows go to a staging table, \
with the parallel method asked for, then one transaction updates the rows whose \
key is in the target and inserts the others. The target table must exist (load it \
once with `Create`, then add its primary key). `key_columns` (`--keycolumns`, \
`"order_id, line_number"`) gives the key, else the primary key of the target. A \
duplicate or NULL key in the source rows stops the run (exit 2) before the target \
is touched. A target column that the source does not have keeps its value in the \
rows updated. Every source and target type (not tested on Netezza). Use it for \
"upsert", "incremental", "only what changed"; when a large part of the table \
changed, `Truncate` can be as fast.
- **`Merge` keeps the target rows absent from the source.** Rows are deleted only \
with `backup_mssql` / `backup_rman` and `CHANGES(..., MODE:net)`, for the rows \
whose `__action` is `D`: with `*` or `__action` in the query, `map_method` `Name`, \
and the primary key of the source as the key. Start each run where the previous one \
ended (`TOLSN` / `TOSCN` of one run = `FROMLSN` / `FROMSCN` of the next): a row \
inserted then deleted in the window is not in the net changes. `WHERE __action IN \
('I', 'U')` keeps the deleted rows. `MODE:all` and `MODE:deletes_only` are refused.
- **ClickHouse** has no transaction: `Merge` only inserts into a \
`ReplacingMergeTree` ordered by the key (read it with `FINAL`); another `MergeTree` \
needs `key_columns`, gets a delete then an insert, and is refused with replicas.
- **Staging table of `Merge`**: temporary without a parallel method, a permanent \
table of the target schema with one. `FASTTRANSFER_MERGE_TEMP_TABLE_TYPE` (`auto`, \
`volatile`, `permanent`, `global_temporary`), `FASTTRANSFER_MERGE_TEMP_TABLE_SCHEMA` \
and `FASTTRANSFER_MERGE_TEMP_TABLE_DATASPACE` (tablespace, filegroup, dbspace, \
storage policy) change it.
- **Source query**: `UNION`, `INTERSECT`, `EXCEPT` / `MINUS` and `WITH` with method \
None, `Create` included; a set operation with a parallel method is refused. Before \
1.5 a set operation stops with "Specified cast is not valid".
- **`map_method`** works the same way on every target. Behaviour change: `Position`, \
the default, used to match the names on `pgsql`, `oradirect` and `teradata` targets: \
give `Name` to keep it. Fixed: `Name` from `pgcopy` to `pgcopy` and with a `pgsql` \
target loaded columns in another order into the wrong ones, without an error.
- **Bundled drivers in 1.5.0**: those of 1.3.0.

## Parallelism in LakeXpress

LakeXpress does NOT accept `--parallelmethod`, `--parallelkey`, or \
`--paralleldegree` flags directly. Instead, configure parallelism through \
`config create` parameters:
- `--fastbcp_p <degree>` — global parallel degree for all tables.
- `--fastbcp_table_config 'schema.table:method:key:degree;...'` — per-table \
parallelism override. Example: \
`'dbo.orders:Timepartition:o_orderdate:16;dbo.lineitem:Ntile:l_orderkey:8'`. \
Methods: `None`, `Physical` (0.6.14+; PostgreSQL, SQL Server, Oracle, Netezza), \
`Ntile`, `RangeId`, `Random`, `DataDriven`, `Timepartition`, `DBPartition`. \
`Ctid`, `Rowid` and `Physloc` are still accepted (sent as `Physical` from \
0.6.16); `SCHEMA.TABLE:None::1` keeps a table on one stream.

Do NOT invent LakeXpress CLI flags. Always use `lakexpress_preview_command` \
to build the correct command.

## Recommended Workflow

Always follow this sequence when building a command:

1. **Get guidance** (optional) — call `{product}_info` with action='workflow' \
to get database-specific tips and the recommended command sequence.
2. **Preview** — call the `preview_*` tool to build and review the exact CLI \
command with passwords masked. If no parallelism method is specified, one is \
auto-suggested based on the source database type. Never skip this step.
3. **Execute** — only after the user has reviewed the preview, call the \
`execute_*` tool with `confirmation=true`.

If the user's intent is unclear or they are new to arpe.io tools, start with \
`arpe_quick_start` to determine which tool and workflow to recommend.
"""
