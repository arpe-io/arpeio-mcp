# Changelog

## [0.3.22] - unreleased

### Added

- **FastTransfer 1.5.0 support**: new registry entry `1.5.0.0`, now the latest known version.
  - **Load mode `Merge`** and `key_columns` (`--keycolumns`): update the rows whose key is in the target, insert the others; with a warning against a binary older than 1.5.0. With a backup source, `CHANGES(...)` must be `MODE:net`, and the rows deleted in the source are deleted from the target.
  - **Column mapping**: a warning when `map_method` `Name` is used with a `pgsql` target, or from `pgcopy` to `pgcopy`, and a binary older than 1.5.0: values could go to the wrong columns.
  - A "FastTransfer 1.5 notes" section in the server instructions (merge, staging table variables, `UNION` and `WITH` in the source query, mapping), and `action="version"` capabilities gain `supports_merge_load_mode`.

### Changed

- The FastTransfer documentation search takes 1.5 as the version served at `/latest/`; 1.4 is at `/1.4/`.

## [0.3.21] - 2027-01-01

### Added

- **FastTransfer 1.4.0 support**: new registry entry `1.4.0.0`, now the latest known version. No new command-line option.
  - **DuckDB with the ADBC and backup types**: `adbc_*`, `backup_mssql` and `backup_rman` to `duckdb`, `duckdb` and `duckdbstream` to `adbc_*` are accepted, with a warning against a binary older than 1.4.0. They were refused.
  - **Remote DuckDB** (`quack:<host>[:<port>]` as the server): described, with a warning against a binary older than 1.4.0; `use_work_tables` refused with it as a target.
  - **Teradata and SAP HANA targets**: the staging tables of a Teradata target (`FASTTRANSFER_TERADATA_STAGING_TABLE`) and the batch size of `hanabulk` are described in the server instructions.
  - A "FastTransfer 1.4 notes" section in the server instructions, and `action="version"` capabilities gain `supports_duckdb_arrow` and `supports_duckdb_quack`.

### Changed

- The FastTransfer documentation search takes 1.4 as the version served at `/latest/`; 1.3 is at `/1.3/`.

## [0.3.20] - 2026-12-26

### Added

- **FastBCP 1.9.0 support**: new registry entry `1.9.0.0`, now the latest known version (1.8.2 was release candidates only). FastBCP 1.9.0 has no new command-line option. The README says "up to 1.9.0".
  - **IBM Informix** (`adbc_informix`, ArpeInformix 0.3.1): new connection type, with a warning against a binary older than 1.9.0. Parquet only; `database` required; trusted authentication refused; Physical (and Ctid, Rowid, Physloc, NZDataSlice) refused; DBPartition accepted with a warning that FastBCP falls back to None. The descriptions give the DRDA listener (port 9089 by default), TLS on a `drsocssl` listener, `SELECT [SKIP n] [FIRST n | LIMIT n]`, and the INTERVAL next to a LOB column. `fastbcp_info` `action="workflow"` has an `adbc_informix` section.
  - **`odbc` on an Informix server**: a workflow section for `odbc` (Informix dialect, `Patch2=15` with IBM's Db2 ODBC/CLI driver, `DATE` written as `TIMESTAMP`, `adbc_informix` recommended).
  - **Random and RangeId**: the descriptions say the key is an integer and the rows with a NULL key go to the first chunk. Warnings against a binary older than 1.9.0: Random and RangeId leave out the rows with a NULL key (and Random those with a negative key), Random fails on SAP HANA, Ntile fails on MySQL.
  - **`backup_mssql` log events**: a `query` on `arpemsbackup.log_events` takes a `WHERE` in the form the driver applies (`commit_time` =, >, >=, <, <=, `BETWEEN`; `action`, `schema_name`, `table_name`, `object_id` = or `IN`; joined by `AND`); any other `WHERE` is refused, as before for the other backup queries. `arpemsbackup.log_events_summary` is accepted. Warnings against a binary older than 1.9.0 for the `WHERE`, the summary and the events read with `.trn` files; `log_events` alone is not gated (FastBCP 1.8.1 reads it).
  - A "FastBCP 1.9 notes" section in the server instructions: Informix, odbc on Informix, the parallel-method fixes, SAP HANA decimals, the log events, TDE and encrypted log backups, the YAML fix, the bundled driver versions and the open points.
  - `action="version"` capabilities gain `parallel_keys_keep_null_rows`, `supports_random_hana_ntile_mysql`, `supports_odbc_informix` and `supports_backup_mssql_log_events_filter`.
- **FastTransfer 1.3.0 support**: new registry entry `1.3.0.0`, now the latest known version. The README says "up to 1.3.0".
  - **IBM Informix** (`adbc_informix`, source and target): new connection type, with a warning against a binary older than 1.3.0. ADBC on both ends; `database` required; trusted authentication, Physical and DBPartition refused. The descriptions give the DRDA listener (port 9089 by default); `fasttransfer_info` `action="workflow"` has `adbc_informix` tips.
  - **Changes of a table**: `CHANGES(...)` in the `query` of `backup_mssql` / `backup_rman`, checked as FastTransfer reads it. Refused: an unknown or repeated key, several clauses, a catalog view, `CHANGES` with `ASOF`, or with `adbc.<driver>.changes` in `connect_string`.
  - **Secret stores** `bao` (OpenBao / HashiCorp Vault) and `keyring`, and `#Field` after a KeePass path, with a warning against a binary older than 1.3.0 (and for `keyring` when `os_type` is `linux`). A warning too for a secret reference in `user`, which takes none.
  - **From the 1.2 releases**: log backups given as paths or URLs in `uri=` or `adbc.arpemsbackup.path` are seen as log backups (applied from 1.2.4, warned before); several certificate keys for an encrypted backup.
  - A "FastTransfer 1.3 notes" section in the server instructions, and `action="version"` capabilities gain `supports_backup_changes` and `supports_secret_vaults`.

### Changed

- ArpeInformix now backs FastBCP's `adbc_informix` (1.9+) and FastTransfer's (1.3+): `adbc_info`, its tool description, the server instructions and `arpe_quick_start` say so.
- **FastTransfer backup queries** follow FastTransfer 1.3: `TOP n` is accepted with `backup_rman` too, and a `WHERE` of simple filters (`column =, >, >=, <, <=`, `BETWEEN`, `IN`, joined by `AND`, or `1 = 0`) is accepted, with a warning when it can only name columns of a table, which the drivers do not filter. It was refused before.
- The FastTransfer documentation search takes 1.3 as the version served at `/latest/`; 1.2 is at `/1.2/`.
- FastTransfer descriptions no longer say that the log of a TDE database is not read: compressed log backups are from 1.2.2, uncompressed ones from 1.3.

## [0.3.19] - 2026-12-22

### Added

- **ArpeInformix** (`arpeinformix`), the ADBC driver for IBM Informix 12.10, 14.10 and 15, at 0.3.1: `adbc_info`, `arpe_release_notes` and the documentation search know it. FastBCP and FastTransfer have no connection type for it, so its record has no FastBCP type.

### Changed

- Current driver versions: ArpeMSSQL 0.8.11, ArpePGSQL 0.6.2, ArpeOracle 0.5.6, ArpeNetezza 0.4.2, ArpeTeradata 0.4.2, ArpeDb2 0.4.10.

## [0.3.18] - 2026-12-16

### Added

- **LakeXpress 0.7.0 and 0.7.1 support**: new registry entries `0.7.0` and `0.7.1`, now the latest known version. The README says "up to 0.7.1".
  - **Partition-level incremental sync** (0.7.1): `incremental_partition_config`, `incremental_partition_safety_lag`, `incremental_partition_tz_column` and `incremental_partition_tz_value` on `config_create`, and the new command `sync_reset_partition` (`sync[reset_partition]`) with `partition_values` or `all_partitions`. One watermark per tag, from SQL Server to Snowflake. The keys of the configuration are checked before the preview, a binary older than 0.7.1 gets a warning, and `action="version"` gains `supports_partition_sync`.
  - **`publish_n_jobs`** (0.7.0) on `config_create`, 1 to 256: the number of tables published at the same time by `sync` on Snowflake, the only target that publishes each table as soon as it is exported.
  - **`parquet_row_group_size`** (0.7.0) on `config_create`, 1 to 100000000 rows.
  - **`force`** (0.7.0) on `sync`, with `resume`: takes over a run left running by a process that is gone. Refused without `resume`, as LakeXpress does (exit 10). The preview explanation says to check that no other process is running it.
  - Version-compatibility warnings: these three options against a binary older than 0.7.0; a Redshift, Databricks or Fabric Warehouse target (in `action="workflow"`) against a binary older than 0.7.0, where an incremental table holds only the rows of its last run.
  - Workflow notes and a "LakeXpress 0.7 notes" section in the server instructions: the per-table publish on Snowflake, the exit codes (45 for a resume with nothing to resume, 40 with the exported tables published, 46), the resume after a crash, the incremental tables of Redshift, Databricks and Fabric Warehouse, the `ALTER TABLE` a LakeXpress database created before 0.7.0 needs for the new options, the bundled FastBCP (1.7.1 up to 0.7.0, 1.8.1 from 0.7.1), and the upper bound of an Oracle `ORA_ROWSCN` incremental table with the grants it needs (0.7.1).
  - `action="version"` capabilities gain `supports_publish_n_jobs`, `supports_parquet_row_group_size`, `supports_resume_force`, `publishes_per_table`, `keeps_every_increment` and `supports_oracle_scn_bound`.
- **FastBCP 1.8.1 support**: new registry entry `1.8.1.0`, now the latest known version (1.7.6 and 1.8.0 were release candidates only). FastBCP 1.8.1 has no new command-line option. The README says "up to 1.8.1".
  - **Secret references**: `{secret:<store>:<path>}` or `{secret:<path>}` in place of the password, in `password` or in `connect_string`, with the stores `env`, `wincred`, `keepass` and `file`. A reference in `password` with a `connect_string` is refused, as FastBCP does, the backup types included. The preview shows a reference instead of masking it, and warns about the `wincred` store when `os_type` is `linux`; connection strings stay masked.
  - **`backup_mssql` at a point in time**: `ASOF(ts:...)` or `ASOF(lsn:...)` at the end of the query. Refused: a malformed or repeated clause, `restore_point` or `restore_log=false` in `connect_string`, and `backup_rman`.
  - **`merge`**: FastBCP 1.8.1 stops on `--merge true` with a Parquet, JSON or Excel output. The descriptions and the server instructions say so, and the preview warns when the detected version (or the latest known one) refuses it. It also warns on a `.gz` output, which cannot be merged.
  - Version-compatibility warnings: a secret reference, `ASOF` or a `lsn:` / `ts:` `restore_point` against a binary older than 1.8.1; `ASOF` without log backups, or with a source that is not a SQL Server backup; a secret with `oraodp`, which cannot take both `'` and `"`.
  - A "FastBCP 1.8 notes" section in the server instructions, also with the TLS profiles of the `adbc_*` types (`FASTBCP_SOURCE_STRICT_SECURITY`), the percent-encoded `DataDriven` folder names, the unknown keys of a YAML config that now stop the run, `FASTBCP_GEOPARQUET_VERSION` and the bundled driver versions.
  - `action="version"` capabilities gain `supports_backup_mssql_point_in_time`, `supports_secret_references`, `supports_tls_profiles` and `refuses_merge_parquet_json_xlsx`; the text also lists the log backups of `backup_mssql`.
- **Doc search**: FastBCP 1.8 is served at `/latest/` and 1.7 moved to `/1.7/`. LakeXpress 0.7 is served at `/latest/`; the 0.6 pages are no longer published, so a 0.6 binary gets the 0.7 pages.
- **LakeXpress 0.6.10 to 0.6.16 support**: new registry entries `0.6.10`, `0.6.11`, `0.6.12`, `0.6.14`, `0.6.15` and `0.6.16` (there is no 0.6.13).
  - **IBM Db2 for LUW and IBM Netezza sources** (0.6.14): `db2` and `netezza` in the source list of the registry, of `lakexpress_info` (`action="capabilities"`, and `source_type` of `action="workflow"`) and of the server instructions. They are set in the credentials file (`"ds_type": "db2"` / `"netezza"`), so the preview cannot see them: `action="workflow"` gives their notes (ADBC driver block of the licence, exit 13 without it; Db2 through `adbc_db2` only, FastBCP 1.7.0+, one stream unless a key-based method is set; Netezza through `adbc_netezza` or `nzsql`, split by data slice, not yet run by LakeXpress against a server), and warns when the detected binary is older than 0.6.14.
  - **`Lz4Raw` compression** (0.6.16): new `compression_type` value, the Parquet `LZ4_RAW` codec. The description, the capabilities and the preview explanation say that `Lz4` is the deprecated framing, which DuckDB (MotherDuck, DuckLake) refuses to read; the workflow notes for these two targets recommend `Lz4Raw`.
  - **`fastbcp_p` 0 and negative degrees** (0.6.16): 0 uses every core of the machine, -N the cores divided by N. `fastbcp_p` is now bounded to -1023..1023 in the model and in the tool schema (`minimum` / `maximum`), the range FastBCP accepts. The preview explanation says what the degree means, and warns that with `n_jobs` above 1 a degree of 0 or below can ask for more streams than there are cores.
  - **`Physical` method** (0.6.16): LakeXpress sends `--method Physical`, never `Ctid`, `Rowid` or `Physloc`. The `fastbcp_table_config` descriptions, the parallelism note and the server instructions list `None`, `Physical`, `Ntile`, `RangeId`, `Random`, `DataDriven`, `Timepartition` and `DBPartition`, and say to set `Physical` from 0.6.14 and `Ctid`, `Rowid` or `Physloc` before (before 0.6.14 LakeXpress stored the method FastBCP prints, `Physical (Ctid)`, which a re-run of the job passes back and FastBCP refuses); the older names are still accepted and sent as `Physical` from 0.6.16 (`PhysLoc` is no longer listed). The workflow notes for PostgreSQL, SQL Server and Oracle say which locator `Physical` resolves to and that up to 0.6.15 the engine-specific name was sent.
  - **`log_level` DEBUG** (0.6.16): the `log_level` descriptions of every command, and the preview explanation of `sync`, `sync[export]` and `run`, say that FastBCP then logs at Debug level too.
  - Version-compatibility warnings: `Lz4Raw` against a binary older than 0.6.16; `fastbcp_p` 0 or below against a binary older than 0.6.16, which runs it on one stream; a `DataDriven` or `Timepartition` method in `fastbcp_table_config` against 0.6.11 to 0.6.14, which fail these exports with exit 41 (fixed in 0.6.15); `Physical` in `fastbcp_table_config` against a binary older than 0.6.14; a `db2` or `netezza` source (in `action="workflow"`) against a binary older than 0.6.14. `action="version"` capabilities gain `supports_auto_parallel_degree`, `sends_physical_method`, `supports_fastbcp_debug_log`, `partitioned_export_broken` and `supports_physical_in_table_config`.
  - Workflow notes and the "LakeXpress 0.6 notes" of the server instructions: the bundled FastBCP (1.6.8 up to 0.6.11, then 1.7.1), exit code 48 (0.6.14, incomplete CDM metadata), the list and delete rights the storage credentials need from 0.6.11, the incremental folder layout of 0.6.10, and the MotherDuck fix of 0.6.16 for `DataDriven` and `Timepartition` exports.

### Changed

- The secret reference and `ASOF` helpers moved from `src/fasttransfer/validators.py` to `src/base/secret_references.py` and `src/base/backup_asof.py`, used by both products. FastTransfer behaves as before.

### Fixed

- FastBCP `merge`: the command now has `--merge true`. `--merge` takes a value, and FastBCP stops on `--merge` alone ("must be followed by a value").
- FastBCP `backup_mssql` / `backup_rman`: the `Physical` method is accepted with a `query`, without `schema` and `table`, and is suggested for it. The driver slices the table that the query names.
- FastBCP: `-X`, the short name of `--sourcepassword`, is masked in the previews and the execution logs (only `-x` was).

## [0.3.17] - 2026-12-14

### Added

- **FastTransfer 1.1.4 to 1.2.0 support**: new registry entries `1.1.4.0`, `1.1.6.0` and `1.2.0.0`, now the latest known version (1.1.1 to 1.1.3 and 1.1.5 only updated the bundled drivers and take the entry before them). The README says "up to 1.2.0". `action="version"` capabilities gain `supports_backup_declared_types` (1.1.4), `supports_backup_point_in_time` and `supports_tls_profiles` (1.1.6), and `supports_secret_references` (1.2).
  - **Secret references** (1.2): `{secret:<store>:<path>}` or `{secret:<path>}` (default store `wincred` on Windows, `file` on Linux) in place of a password, with the stores `env`, `wincred` (Windows only), `keepass` (`Group/Sub/Title` or `uuid:<UUID>`) and `file` (`$CREDENTIALS_DIRECTORY`, else `/run/secrets`). The `password` and `connect_string` descriptions, a "Passwords: secret references" section of `action="workflow"` (with the `FASTTRANSFER_SECRETS_*` environment variables and the `Secrets` section of the settings file) and the server instructions describe them. A reference in `password` with a `connect_string` on the same side is refused, with FastTransfer's message (put the reference in the connection string). The preview shows a password given as a reference instead of masking it, says that it is read before connecting and that PowerShell needs single quotes, and warns about the `wincred` store when `os_type` is `linux`; connection strings stay masked. The reference survives the `command_string` round trip to the execute tool unchanged.
  - **`backup_mssql` log backups applied** (1.1.6): `.trn` files named in `database` (or in `adbc.arpemsbackup.file`) are applied, so the table is read as of the end of the last one; before 1.1.6 they were ignored without a word. The preview explanation says so; `adbc.arpemsbackup.restore_log=false` reads the full and differential backups alone.
  - **`backup_mssql` at a point in time** (1.1.6): `ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff])` or `ASOF(lsn:<lsn>)` at the end of the query, after `[TOP n] * | columns FROM [schema.]table`. The clause is found as FastTransfer finds it, in the live SQL only (not in a comment, a string or a quoted name). Refused: a malformed or repeated clause, `ASOF` with `adbc.arpemsbackup.restore_point` in `connect_string` (one point per read), `ASOF` with `backup_rman` or a database source. The preview explanation names the point; the workflow tips and the server instructions give the prerequisites (FULL recovery model, an unbroken log backup chain from a full or differential backup to the point, the certificate of encrypted log backups; no Change Data Capture; not for the log of a TDE database nor In-Memory OLTP tables) and the `lsn:`, `ts:`, `set:` and `asof:` values that `FASTTRANSFER_BACKUP_RESTORE_POINT` takes from 1.1.6.
  - **TLS profiles** (1.1.6): `FASTTRANSFER_SOURCE_STRICT_SECURITY` / `FASTTRANSFER_TARGET_STRICT_SECURITY` = `default`, `pqc`, `cnsa2` or `cnsa1` on the `adbc_*` connections, a profile in the connection string winning, and what is and is not verified, in the ADBC workflow tips, the `connect_string` descriptions and the server instructions.
  - Version-compatibility warnings: a secret reference in a password or a connection string against a binary older than 1.2, which takes it literally; `ASOF`, `.trn` files, or a `lsn:` / `ts:` `restore_point`, against a binary older than 1.1.6; `Create` from a `backup_mssql` source against a binary older than 1.1.4, which creates the table with generic column types. On 1.1.6+: `ASOF` without log backups among the files. On 1.2: a secret with an Oracle native type (`oraodp`, `orabulk`, `oradirect`), which cannot take a secret holding both `'` and `"`.
  - The server instructions gain a "FastTransfer 1.2 notes" section, with the version of each feature (1.1.4, 1.1.6 or 1.2), the smaller changes (emoji column names with `map_method` `Name` on `adbc_mssql` targets, log masking) and the driver versions bundled in 1.2.0 (ArpeMSSQL 0.8.10, ArpePGSQL 0.5.11, ArpeOracle 0.5.3, ArpeNetezza 0.3.16, ArpeDb2 0.4.8, ArpeTeradata 0.4.3, ArpeMSBackup 0.10.0, ArpeOraBackup 0.4.1).
  - FastTransfer 1.2 docs added to doc search, served at `/latest/` since 1.2 is the latest version of the docs site; the 1.1 pages moved to `/1.1/`. A search with a 1.2 binary (or no binary) crawls the 1.2 pages.
  - Tests: `tests/test_fasttransfer/test_secrets_point_in_time.py`; latest version 1.2.0.

## [0.3.16] - 2026-12-03

### Added

- **FastBCP 1.7.3 to 1.7.5 support: SQL Server log backups with `backup_mssql`**. New registry entries `1.7.3.0`, `1.7.4.0` and `1.7.5.0`, now the latest known version. The README says "up to 1.7.5".
  - **Log backups** (1.7.5): `.trn` files named in `database` are applied, so the table is read as it is at the end of the last log backup. The `database` description gives the form (`sales_full.bak;sales_log_*.trn`) and warns that a pattern such as `*` also applies the `.trn` files it matches (`*.bak` reads without the log). `database` also takes paths and `**`, as for `backup_rman`. The preview explanation says when log backups are applied.
  - **The log held in the `.bak` files**: `FASTBCP_APPLY_SOURCEDB_LOGS=true` (1.7.5) and `adbc.arpemsbackup.restore_log=true|false` in `connect_string` (1.7.4), which wins over the `.trn` files and the variable, are described in the tool schema, the workflow tips and the server instructions.
  - **The changes of a table** (1.7.3): `adbc.arpemsbackup.read_mode` = `changes`, `net_changes` or `deletes` in `connect_string`. As in the docs, the directory and the files can then be given as driver options (`adbc.arpemsbackup.path`, `adbc.arpemsbackup.file`), with `server` and `database` left empty: the preview no longer asks for them. A read mode with another method than `None`, or with `restore_log=true`, is refused, and the preview no longer auto-suggests `Physical` for it.
  - Version-compatibility warnings: `.trn` files or paths in the `backup_mssql` `database` against a binary older than 1.7.5, `restore_log` older than 1.7.4, `read_mode` older than 1.7.3. `action="version"` capabilities gain `supports_backup_mssql_changes`, `supports_backup_mssql_restore_log` and `supports_backup_mssql_log_backups`.
  - The server instructions gain a "`backup_mssql` and the SQL Server transaction log" section: what cannot be replayed fails the export, naming it (a transaction still open at the end of the log, a bulk load under `BULK_LOGGED`, the log of a TDE database, an encrypted log backup without its key).

## [0.3.15] - 2026-11-24

### Added

- **FastTransfer 1.1.0 support**: new registry entry `1.1.0.0`, now the latest known version. The README says "up to 1.1.0".
  - New load modes `Create` and `Replace` (`--loadmode`). `Create` creates the target table from the source when it does not exist, then loads it; when the table exists it is truncated and loaded. `Replace` is an alias of `Create`. The preview explanation says that an existing table is truncated.
  - New `infer_data_type` option (`--inferdatatype`): `fast`, `allvarchar` or `best`, how `Create` derives the column types. The description names the three environment variables `FASTTRANSFER_INFER_DEFAULT_STRING_MAXSIZE`, `FASTTRANSFER_INFER_STRING_MARGIN` and `FASTTRANSFER_INFER_SAMPLE_PERCENT`.
  - New `backup_mssql` (SQL Server `.bak` files) and `backup_rman` (Oracle RMAN backup sets) source types, read without restoring them. The target must be an `adbc_*` type; `server` is the directory of the backup files and `database` their names or patterns separated by `;`; no login is asked, and `user` / `password` are the private key file of the certificate and its password for an encrypted `backup_mssql` backup. Only the methods `None` and `Physical` (resolved to Pages) are accepted, and a `query` is limited to `SELECT * | col [, col...] FROM [schema.]table` (`TOP n` for `backup_mssql`). A backup type as a target is refused. Parallelism suggestions give `Physical` for them.
  - SQL Server `server` (`mssql`, `msbulk`, `msoledbsql`, `adbc_mssql`, and `oledb` with a SQL Server provider): the `tcp:` prefix and `host\INSTANCE:port` are refused with the form to use, as FastTransfer 1.1 does before any connection.
  - Version-compatibility warnings: a backup source, `Create` or `infer_data_type` against a binary older than 1.1; `Replace` against a binary older than 1.1, where it behaves like `Append`; `host:port` as the SQL Server `server` of a native type (`mssql`, `msbulk`, `msoledbsql`, `oledb` with a SQL Server provider) against a binary older than 1.1, which takes it for a host name. On 1.1+: `infer_data_type` with another load mode than `Create` (ignored by FastTransfer), `allvarchar` with a generic `odbc` or `oledb` source, and `allvarchar` or `best` with a query read by a physical method.
  - `fasttransfer_info`: `action="combinations"` lists the backup sources and the `Create` load mode; `action="workflow"` gains a "Load mode" section, a "Backup source" section for the two backup types (files to give, encrypted backups, restricted query, version read, index, the `FASTTRANSFER_BACKUP_RESTORE_MODE`, `FASTTRANSFER_BACKUP_RESTORE_POINT` and `FASTTRANSFER_INDEX_DIR` environment variables) and the `FASTTRANSFER_ADBC_SSLMODE` environment variable for `adbc_pgsql` and `adbc_netezza`; `action="version"` capabilities gain `supports_create_load_mode` and `supports_mssql_host_colon_port`.
  - The server instructions gain a "FastTransfer 1.1 notes" section, with the driver versions bundled in 1.1.0 (ArpeMSSQL 0.8.4, ArpePGSQL 0.5.6, ArpeOracle 0.4.8, ArpeNetezza 0.3.12, ArpeDb2 0.4.3, ArpeTeradata 0.3.8, ArpeMSBackup 0.4.1, ArpeOraBackup 0.3.1), and the parallelism table says that `Physical` resolves to Pages for the backup types in FastTransfer 1.1+ too.
  - FastTransfer 1.1 docs added to doc search, served at `/latest/` since 1.1 is the latest version of the docs site; the 1.0 pages moved to `/1.0/`. A search with a 1.1 binary (or no binary) crawls the 1.1 pages.

### Changed

- **FastTransfer workflow tips**: the `pgcopy` target tip says that the lost fractional seconds and the `bytea` values written as `System.Byte[]` are fixed in 1.1 (the `timestamptz` shift is not); the `adbc_db2` target tip says that from 1.1 each stream of a parallel load commits every 50,000 rows; the ADBC tips say that the target table must exist unless `load_mode` is `Create`.
- The FastTransfer `server` descriptions give the SQL Server forms (`host`, `host:port`, `host,port`, `host\INSTANCE`, `host\INSTANCE,port`).
- Removed the FastTransfer and FastBCP `handle_validate_connection` handlers and their `ConnectionValidationRequest` models (#9): no tool has routed to them since the `*_validate_connection` tools were removed in 0.3.0.

### Fixed

- **FastTransfer `file_input` description**: `--fileinput` is a file holding the SQL query to run on the source, not a data file to import. Files are imported through a `duckdbstream` source and a query.
- **Execute tools (FastTransfer, FastBCP, LakeXpress, MigratorXpress) ran another command than the one previewed** (#4): the preview joined the argv with spaces and the execute tool split it again with POSIX rules, so backslashes were dropped (`D:\MSSQL\BACKUPS` became `D:MSSQLBACKUPS`, `host\SS2025` became `hostSS2025`) and a query was cut at each space. The preview now quotes `command_string` with `shlex.join`, and the execute tools take the `command` list as well as the string.
- **FastTransfer `log_level`** (#5): `fatal`, which FastTransfer refuses, is replaced by `verbose`, which it accepts (`error`, `warning`, `information`, `debug`, `verbose`).
- **FastTransfer target `schema` is required** (#6): it was described as optional ("Omit to use the database default schema"), but FastTransfer stops with `Target Schema is mandatory` without `--targetschema`. The preview now refuses a target without `schema`, and the tool schema lists it as required.
- **FastTransfer `degree` bounds** (#7): the preview accepted any negative value and refused `1024`; it now takes `-32` to `1024`, the bounds of the FastTransfer parser, and the tool schema gives them as `minimum` / `maximum`.
- **FastTransfer preview explanation for `file_input`** (#8): it said "Import file ... into <database>"; it now says that the query read from that file is run on the source.
- **Test suite on Windows** (#10): 8 tests failed. Paths are compared as `Path` objects or parts instead of `/`-separated strings, and the four "non-executable binary" tests are skipped on Windows, which has no execute permission bit.

## [0.3.14] - 2026-11-19

### Added

- **FastTransfer 1.0.0 support**: new registry entry `1.0.0.0`, now the latest known version. The README says "up to 1.0.0".
  - New `adbc_mssql`, `adbc_pgsql`, `adbc_oracle`, `adbc_netezza`, `adbc_db2` (Db2 for LUW) and `adbc_teradata` connection types, as sources and as targets, backed by the Arpe ADBC drivers bundled in FastTransfer. ADBC is needed on both ends: an `adbc_*` type with a native type is refused with FastTransfer's message, and so is `use_work_tables` with an ADBC target, and `trusted_auth` with `adbc_netezza`. `server` is `host`, `host:port` or `host,port`; a `connect_string` uses the driver's `uri=...` form.
  - New `Physical` parallel method (1.0+): the physical row location, resolved from the source connection type to Ctid (`pgsql`, `pgcopy`, `adbc_pgsql`), Rowid (`oraodp`, `adbc_oracle`), Physloc (`mssql`, `msoledbsql`, `adbc_mssql`) or NZDataSlice (`nzsql`, `nzbulk`, `nzoledb`, `adbc_netezza`); other sources are rejected, `odbc` and `oledb` with a hint. Parallelism suggestions, the auto-suggestion of `fasttransfer_preview_transfer` and the workflow tips recommend `Physical` on a 1.0+ binary and the engine-specific name on an older one.
  - `Physical`, `Ctid`, `Rowid` and `Physloc` require the source `schema` and `table`, as FastTransfer 1.0 does (Netezza needs neither). A `query` can be given next to them: it filters the table, and the command then carries `--sourcetable` and `--query`. Any other method still takes a table or a query, not both.
  - `DBPartition` accepts the `adbc_mssql`, `adbc_pgsql`, `adbc_oracle` and `adbc_teradata` sources, and `adbc_db2` (range-partitioned Db2 for LUW tables).
  - Version-compatibility warnings: an `adbc_*` type or `Physical` against a binary older than 1.0; `Ctid`, `Rowid`, `Physloc` or `NZDataSlice` against 1.0+ (deprecated, removed in 2.0; not for `Physloc` through an `odbc` source, where `Physical` is refused); `NZDataSlice` without schema and table or with a `nzbulk` / `nzoledb` source, or `Physloc` with a `msoledbsql` source, against a binary older than 1.0; and `use_work_tables` with an `msbulk` or `pgcopy` target against a binary older than 1.0, where the merge fails, nothing is loaded and the exit code is still 0.
  - `fasttransfer_info`: `action="combinations"` lists the ADBC types and the pairing rule; `action="workflow"` gives ADBC notes (license block, exact case of the target names, connection, platforms), flags a mixed pair, and adds target tips for `adbc_mssql`, `adbc_pgsql`, `adbc_db2`, `adbc_teradata`, `pgcopy` and `orabulk`, with the known limitations of 1.0.
  - The server instructions gain a "FastTransfer 1.0 notes" section, and the parallelism table says that `Physical` covers FastTransfer 1.0+.
  - FastTransfer 1.0 docs added to doc search: 1.0 is the version served at `/latest/`, and 0.18 is now crawled from `/0.18/`. The docs cache is keyed by doc version: the first search with a 1.0 binary (or no binary) crawls the FastTransfer pages again.
- **LakeXpress 0.6.9 support**: new registry entry, with no option change. The README says "up to 0.6.9".
  - A large table set with `incremental_table` is split between the `fastbcp_p` threads from 0.6.9, like a full export (`Ctid` on PostgreSQL, `Physloc` on SQL Server, `Rowid` on Oracle); up to 0.6.8 it is read by a single thread. `lakexpress_info` with `action="workflow"` says so for these three sources, and the "LakeXpress 0.6 notes" of the server instructions gain a "Large incremental tables" entry: one file per thread, and `SCHEMA.TABLE:None::1` in `fastbcp_table_config` to keep a single thread.
  - The exit codes of the server instructions say that before 0.6.9 a run of more than 100 tables with `n_jobs` above 1 exports every table but reports those beyond 100 as failed, with exit code 40.
- **LakeXpress, Oracle source**: `lakexpress_info` with `action="workflow"` and the "LakeXpress 0.6 notes" of the server instructions say that the `Rowid` split of a large Oracle table needs `SELECT_CATALOG_ROLE` (FastBCP reads `DBA_EXTENTS`, `DBA_SEGMENTS` and `DBA_OBJECTS` to build the `ROWID` ranges), what the error looks like without it, and how to do without the role (`SCHEMA.TABLE:None::1` or a key-based method in `fastbcp_table_config`). Tables below `large_table_threshold` and syncs with `fastbcp_p` 1 do not need it. Up to LakeXpress 0.6.8 an incremental table is read by a single thread and does not need the role; 0.6.9+ splits it like a full export, so an incremental sync that worked without the role fails on its large tables after the upgrade.

### Changed

- **FastTransfer parallelism suggestions**: a generic `odbc` or `oledb` source without a numeric key is no longer given `Physloc` (the engine behind the driver is unknown, and `oledb` never accepted it); a key-based method is suggested instead. `Physloc` is rejected with an `oledb` source. On a binary older than 1.0, `msoledbsql`, `nzbulk` and `nzoledb` sources get a key-based method too, as these versions accept the physical split with `mssql` and `nzsql` only.
- The `use_work_tables` description and the SQL Server target tip say that it is for FastTransfer 1.0+ only with an `msbulk` or `pgcopy` target.

### Fixed

- **FastTransfer `use_work_tables: false` emitted `--useworktables`**: the switch is now only added when the option is true.
- **`fasttransfer_preview_transfer` without a `method` failed for sources with no physical-location split** (MySQL, Teradata, SAP HANA, ClickHouse, DuckDB...): `Ntile` was auto-suggested without a key column, and the call ended in a validation error ("Method 'Ntile' requires distribute_key_column"). The auto-suggestion is now limited to the physical-location methods, and only when they can run (schema and table given, or a Netezza source on 1.0+); otherwise the command keeps method `None`.

## [0.3.13] - 2026-11-19

### Changed

- **MigratorXpress doc search has a `0.8` doc version**: a detected 0.8.x binary (or no binary) is now matched to `0.8` instead of falling back to `0.7`. The docs site has no page set per series for 0.7 and 0.8 (`/0.7/` and `/0.8/` return 404, `/latest/` documents both), so the two doc versions are crawled from `/latest/`. A 0.7.x binary keeps `0.7`, a 0.6.x binary keeps `0.6` at `/0.6/`. The docs cache is keyed by doc version: the first search after the upgrade crawls the MigratorXpress pages again.

### Fixed

- **MigratorXpress intro page missing from doc search**: the docs sitemap lists the root page of a version without a trailing slash (`/latest`), and the crawl kept only the URLs starting with `/latest/`. The page is now crawled, so `search_docs` finds its overview and `arpe_release_notes` returns its "What's new in 0.7" section again. A docs cache written by an earlier version is replaced when it expires (7 days).
- **No MigratorXpress docs with a 0.6.x binary**: the docs sitemap no longer lists the `/0.6/` pages, so nothing was indexed. When the sitemap lists no page of the selected doc version, the crawler now starts at the root page of that version and follows the links that stay under it (19 pages for 0.6).

## [0.3.12] - 2026-11-18

### Added

- **LakeXpress 0.5.0 and 0.6.0 to 0.6.8 support**: new registry entries. The sources, storage backends, publish targets and commands are those of 0.4.10.
  - New `unbounded_number_type` option on `config_create` (0.6.5+) builds `--unbounded_number_type {decimal,varchar,decimal_strict}`: the Snowflake type of an Oracle `NUMBER` declared without precision. `varchar` and `decimal_strict` are refused without a `publish_target`, as LakeXpress stops such a sync with exit code 10. A version-compatibility warning is raised against a binary older than 0.6.5.
  - New `license_file` option on every command builds `--license_file <path>`. LakeXpress 0.6.0+ does not run without a license file.
  - `lakexpress_info` reports two new feature flags with `action="version"` (license required, unbounded number type), the extraction path of each source (ADBC or native) with `action="capabilities"`, and notes on the license, ADBC extraction and Oracle to Snowflake with `action="workflow"`.
  - The server instructions gain a "LakeXpress 0.6 notes" section: license, exit codes 41, 43 (0.6.8+) and 44 to 47, ADBC extraction, Oracle to Snowflake, Snowflake sessions in UTC (0.6.6+), and the incremental watermark that moves at publish for a sync with a publish target (0.6.8+).
  - LakeXpress 0.6.6 to 0.6.8 change no option. `lakexpress_info` with `action="workflow"` notes the Snowflake session time zone and the 0.6.8 incremental fixes for a Snowflake target, and the watermark change for any publish target.
- **MigratorXpress 0.8.0, 0.8.1 and 0.8.2 support**: new registry entries. The sources, targets and tasks are those of 0.7.3.
  - New `with_xid` option (0.8.0+) builds `--with_xid`: skip an Oracle or Netezza table whose max `ROWID` / `CREATEXID` is unchanged since the last run. From 0.8.0 this skip is off by default, and `without_xid` is deprecated and ignored. Version-compatibility warnings are raised when `with_xid` is used against a binary older than 0.8.0, when `without_xid` is used against 0.8.0+, and when `with_xid` is combined with `drop_tables_if_exists=true`, which makes MigratorXpress ignore it.
  - `migratorxpress_info` reports two new feature flags with `action="version"` (`with_xid`, license required), and notes on the license and on `with_xid` (Oracle and Netezza sources) with `action="workflow"`.
  - The `license_file` description says that MigratorXpress 0.8.0+ does not run without a license file and where it is looked for. The `fasttransfer_dir_path` description says that the 0.8.0+ package bundles FastTransfer in `engine/`.
- **FastTransfer 0.18.2 support**: new registry entry `0.18.2.0`, with no option change. This version has no trial mode and exits with code 99 without a license file: `fasttransfer_info` reports a "License Required" feature flag with `action="version"`, and the `license_path` description says where the license is looked for.
- The server instructions gain a "MigratorXpress 0.8 and FastTransfer 0.18.2 notes" section: license files, `with_xid`, and the exit codes 40 and 41 of a `diff` step with tables that could not be compared (0.8.2+).

### Changed

- **Latest ADBC driver versions**: ArpeMSSQL 0.8.2, ArpePGSQL 0.5.4, ArpeOracle 0.4.7, ArpeNetezza 0.3.11, ArpeTeradata 0.3.8, ArpeDb2 0.4.2, as listed by the installer (`install.sh --list`). ArpeOracle's authentication says that the token methods (OCI IAM token, OAuth2 / Microsoft Entra ID) need a TLS connection that verifies the server certificate, as the driver requires from 0.4.6.

### Fixed

- **LakeXpress `license` was described as a path** but is emitted as `--license`, which takes the license text. The description now says so, and a path goes in the new `license_file`.
- **LakeXpress doc search** crawled doc versions that are no longer published (0.2, 0.4). The site publishes 0.3 and 0.6, the latter at `/latest/`.

## [0.3.11] - 2026-11-16

### Added

- **FastBCP 1.5, 1.6 and 1.7 support** (registry entries `1.5.0.0`, `1.6.0.0`, `1.6.6.0`, `1.6.8.0` and `1.7.0.0`):
  - New `adbc_db2` connection type (1.7+), read through the embedded ArpeDb2 ADBC driver, no IBM client needed. `server` is `host[:port]` (port 50000 by default), `database` is required, user/password or `connect_string`; trusted authentication is refused with FastBCP's message. Parquet only. Parallel methods `None`, `Random`, `DataDriven`, `RangeId`, `Ntile`, `Timepartition` and `DBPartition` (range-partitioned Db2 for LUW tables); `Physical` is rejected. Workflow tip like the `adbc_teradata` one.
  - New `backup_mssql` connection type (1.5+): tables read straight from SQL Server `.bak` files, without restoring them. `server` is the backup directory, `database` the file names or patterns separated by `;`; no login, except the certificate's private key file in `user` (and its password) for encrypted or TDE backups (1.6.6+). A `connect_string` (driver options) can go with them.
  - New `backup_rman` connection type (1.6+): tables read straight from Oracle RMAN backup sets. `server` is the directory of the pieces, `database` their names or patterns separated by `;` (paths and `**` since 1.6.8, for incremental chains); no credentials.
  - Both backup types write Parquet only, accept only the `None` and `Physical` methods (`Physical` resolves to Pages and needs `schema` and `table`), and limit `query` to `SELECT * | col1, col2, ... FROM [schema.]table` (`[[container.]owner.]table` for `backup_rman`), as FastBCP does. Parallelism suggestions recommend `Physical` for them. Workflow tips cover the file naming, the key file and the `FASTBCP_BACKUP_RESTORE_POINT`, `FASTBCP_BACKUP_RESTORE_MODE` and `FASTBCP_INDEX_DIR` variables.
  - Version-compatibility warnings when `backup_mssql`, `backup_rman` or `adbc_db2` is used against an older binary, when a `backup_mssql` key file is given to a pre-1.6.6 binary, and when a `backup_rman` `database` uses paths or `**` on a pre-1.6.8 binary.
  - FastBCP 1.5, 1.6 and 1.7 docs added to doc search; 1.7 is now the version served at `/latest/` (1.6 at `/1.6/`, 1.4 at `/1.4/`).

### Changed

- FastBCP commands are built with `--parallelmethod` and `--paralleldegree`, the names the FastBCP docs use, instead of their aliases `--method` and `--degree` (accepted by every supported FastBCP version).
- Connection types, parallel methods, output formats, Parquet compressions, bool formats, log levels and application intents are matched case-insensitively by the validators, like FastBCP 1.7, and always emitted in their canonical spelling (which older FastBCP versions require). The tool input schemas still list the canonical spellings.
- `adbc_teradata` with trusted authentication is now rejected, with FastBCP's message.
- **ArpeDb2** backs the FastBCP `adbc_db2` connection type (FastBCP 1.7+): `adbc_info`, the ADBC capabilities resource and the server instructions name it.
- Server instructions: `DBPartition` covers Db2 for LUW, `Physical` resolves to Pages on backups, and a new section describes the backup connection types. `fastbcp_info` formats lists the backup types and says which types write Parquet only.

## [0.3.10] - 2026-11-13

### Added

- **ArpeDb2 0.4.0** (IBM Db2 for LUW and Db2 for i, load name `arpedb2`) is listed as a published driver: `adbc_info` returns its load name, URI, authentication, installers and docs links, and `arpe_release_notes` accepts `arpedb2`. It has no FastBCP connection type.

### Changed

- **Latest ADBC driver versions**: ArpeMSSQL 0.8.0, ArpePGSQL 0.5.2, ArpeOracle 0.4.5, ArpeNetezza 0.3.9, ArpeTeradata 0.3.6. ArpePGSQL and ArpeOracle list Kerberos on Linux among their authentication methods.

## [0.3.9] - 2026-10-22

### Added

- **FastTransfer 0.18 support** (registry entries `0.18.0.0` and `0.18.1.0`; 0.18.1 is a security and maintenance release with no CLI changes):
  - New `DBPartition` parallel method (0.18+): one stream per native table partition, biggest first, for SQL Server (`mssql`, `msoledbsql`), PostgreSQL (`pgsql`, `pgcopy`), Oracle (`oraodp`), MySQL (`mysql`) and Teradata (`teradata`, row partitioning only) sources. It needs `schema` and `table` (no query or file input) and no key column. The validator rejects other sources, which FastTransfer would silently run as a single stream.
  - New `Timepartition` parallel method (0.18+): one stream per year, month, day or ISO week of a date column, biggest first. `distribute_key_column` is a tuple, `(date_col,year)`, `(date_col,year,month)`, `(date_col,year,month,day)` or `(date_col,year,week)`; the validator checks it and normalizes spacing and case of the time parts. Works with a table or a query.
  - Version-compatibility warnings when `DBPartition` or `Timepartition` is used against a pre-0.18 binary.
  - `FASTTRANSFER_DATEFORMAT` (0.18+, `yyyy-MM-dd` or `yyyyMMdd`, format of the `Timepartition` date bounds) is mentioned in the preview explanation and the workflow tips.
  - Workflow tips: `DBPartition` for partitioned SQL Server, PostgreSQL, Oracle, MySQL and Teradata tables (new Teradata tip), `Timepartition` for date columns, and an `msbulk` target tip on the sorted hint, no longer sent to a partitioned rowstore clustered index since 0.18 (`FASTTRANSFER_SORTEDINPUT=true` forces it).
  - FastTransfer 0.18 docs added to doc search; 0.18 is now the version served at `/latest/` (0.17 stays at `/0.17/`).

### Changed

- Server instructions list `DBPartition` and `Timepartition` for FastTransfer 0.18+ as well as FastBCP.
- **MigratorXpress docs moved to [migratorxpress-docs.arpe.io](https://migratorxpress-docs.arpe.io/)**: the old GitHub Pages site (aetperf.github.io/MigratorXpress-Documentation) is unpublished, so `search_docs` returned no MigratorXpress pages. The new site is crawled from its root `sitemap.xml`, limited to the pages of one doc version (new `DOC_URL_SCOPES` setting): a detected 0.7.x binary (or no binary) gets the 0.7 docs at `/latest/`, a 0.6.x binary the 0.6 docs at `/0.6/`. MigratorXpress doc versions are now `0.6` and `0.7` instead of one per patch release.
- `arpe_release_notes` for `migratorxpress`: the docs publish no release-notes pages (the old ones already returned 404). The tool now returns the "What's new in 0.7" section of the 0.7 docs home page when it is indexed (for `version` `0.7` or a `0.7.x` patch), and otherwise says that MigratorXpress has no published release notes and links to the docs, instead of suggesting a crawl. Both answers carry `release_notes_published: false` and `docs_url` in the structured output.

## [0.3.8] - 2026-10-22

### Added

- **Arpe ADBC drivers**, under their commercial names and latest published versions: ArpeMSSQL 0.7.6 (SQL Server, Azure SQL, Fabric), ArpePGSQL 0.4.7 (PostgreSQL), ArpeOracle 0.4.2 (Oracle, Oracle Cloud ADB), ArpeNetezza 0.3.7 (IBM Netezza, load name `arpenz`) and the new ArpeTeradata 0.3.5 (Teradata). ArpeDb2 is listed as announced.
  - New `adbc_info` tool: lists the family, or returns one driver's load name, option prefix, connection URI, authentication methods, one-line installers, licence lookup order, FastBCP `adbc_*` connection type and docs links. Accepts the commercial name, the load name or the FastBCP type.
  - New `arpeio://capabilities/adbc-drivers` resource with the same data.
  - [adbc-drivers-docs.arpe.io](https://adbc-drivers-docs.arpe.io/) added to `search_docs` (crawled from its XML sitemap).
  - `arpe_release_notes` accepts a driver load name (`arpemssql`, `arpepgsql`, `arpeoracle`, `arpenz`, `arpeteradata`) and returns that driver's "What's new" history, or the releases matching `version` (`0.3.5`, or a prefix such as `0.3`).
  - `arpe_quick_start` recognises ADBC / Arrow / dataframe use cases and recommends the drivers (or FastBCP's `adbc_*` types for file exports).
  - Server instructions gain an "Arpe ADBC drivers" section, and the FastBCP ADBC section names the driver behind each connection type.

### Changed

- FastBCP workflow tips and the `source_type` description name the driver behind each `adbc_*` type (ArpeMSSQL, ArpePGSQL, ArpeOracle, ArpeNetezza, ArpeTeradata).
- Doc search strips the zero-width anchor character Docusaurus appends to headings.

## [0.3.7] - 2026-10-22

### Added

- **FastBCP 1.4 support** (registry entry `1.4.0.0`):
  - New `adbc_teradata` connection type (1.4+), read through the embedded ArpeTeradata ADBC driver. Like the other ADBC types it writes Parquet only; parallelism follows the native `teradata` type (`DBPartition` on PPI tables, `Ntile`, `RangeId`…). Workflow tips cover the TLS / TTU logon and the refused trusted authentication.
  - New `Physical` parallel method (1.4+): splits on the physical row location, resolved by FastBCP to `Ctid` (PostgreSQL), `Rowid` (Oracle), `Physloc` (SQL Server) or `NZDataSlice` (Netezza), native and ADBC. It needs `schema` and `table` (no query) and no key column. Other sources (`odbc`, `oledb`, `mysql`, `clickhouse`, `hana`, `teradata`, `adbc_teradata`) are rejected, as FastBCP does.
  - Version-compatibility warnings when `adbc_teradata` or `Physical` is used against a pre-1.4 binary, and a deprecation warning when `Ctid`, `Rowid`, `Physloc` or `NZDataSlice` is used against 1.4+ (removed in FastBCP 2.0).
  - FastBCP 1.4 docs added to doc search; 1.4 is now the version served at `/latest/` (1.3 moved to `/1.3/`).

### Changed

- Parallelism suggestions recommend `Physical` instead of `Ctid` / `Rowid` / `Physloc` / `NZDataSlice` when the detected binary is 1.4+ (or undetected), and keep the engine-specific names for older binaries. `odbc` / `oledb` sources no longer get `Physloc` (FastBCP cannot tell the engine behind them). A numeric non-identity key on a medium table now gets `Ntile` instead of `Random`, which the FastBCP parallel-method guide advises against in production.
- The preview tool only auto-suggests a physical-location method when both `schema` and `table` are given.
- `Rowid` and `Physloc` require `schema` and `table`, matching FastBCP 1.4.
- Evaluation questions 1-4 updated for `Physical` (answer key: `Physical`, then the strategies it resolves to on Oracle, SQL Server and Netezza).

## [0.3.6] - 2026-10-13

### Added

- **FastBCP 1.3 support** (registry entry `1.3.0.0`, also covering the 1.3.1 bug-fix release):
  - New `adbc_netezza` connection type (1.3+), read through the Arpe Netezza ADBC driver. Like the other ADBC types it writes Parquet only, and parallelism follows the native `nzsql` type (`NZDataSlice`).
  - New `DBPartition` parallel method (1.3+): one chunk per native table partition, for SQL Server, PostgreSQL, Oracle, MySQL and Teradata sources (native and ADBC). It needs `schema` and `table` (no query) and no key column. The validator rejects other sources, which FastBCP would silently run unpartitioned.
  - Version-compatibility warnings when `adbc_netezza` or `DBPartition` is used against a pre-1.3 binary.
  - FastBCP 1.3 docs added to doc search; 1.3 is now the version served at `/latest/` (1.2 moved to `/1.2/`).
- **FastTransfer 0.17.1 support**: registry entry. Bug-fix release (Oracle Ntile date boundaries, 300s timeout on parallel planning queries); no CLI changes.
- **MigratorXpress 0.7.2 / 0.7.3 support**: registry entries and doc versions.
  - `source_db_name` and `target_db_name` are optional for a migration run (0.7.2+ reads them from the auth entries). A warning is emitted when they are omitted on an older binary, and `source_db_name` is flagged as deprecated on 0.7.2+.
  - 0.7.2+ capabilities list SQL Server and PostgreSQL as the only targets (MySQL and Oracle are marked pre-0.7.2). The PostgreSQL tracking DB is now listed.
  - Workflow suggestions follow the new pre-flight rules: no `copy_fk` (or `all`) for PostgreSQL targets, no constraint step for Netezza sources, and notes for unsupported source/target pairs.

### Fixed

- **MigratorXpress `drop_tables_if_exists="false"` dropped tables on pre-0.7.2 binaries**, which read any value as true. The command builder now leaves the flag out when it is `false` (the default in every version).

## [0.3.5] - 2026-09-24

### Fixed

- **Server crashed on startup with mcp 2.x** (`AttributeError: 'Server' object has no attribute 'list_prompts'`). The `mcp` dependency had no upper bound, so fresh installs (including the Hugging Face Space build) pulled mcp 2.2.0, which removed the low-level server decorator API. Pinned `mcp>=1.0.0,<2`.

## [0.3.4] - 2026-09-24

### Added

- **FastBCP 1.0 / 1.1 / 1.2 support** with the new ADBC connection types, which read through the Arpe ADBC drivers:
  - `adbc_mssql` (1.0+), `adbc_pgsql` (1.1+), `adbc_oracle` (1.2+) added to the `source.type` enum and to the capability registry (new entries `1.0.0.0`, `1.1.0.0`, `1.2.0.0`).
  - ADBC types only produce Parquet output (FastBCP rejects other formats), so the validator refuses non-parquet formats with a hint to use the native type.
  - Parallelism validation and suggestions follow the native type behind each ADBC type (`adbc_pgsql` → Ctid, `adbc_oracle` → Rowid, `adbc_mssql` → Physloc).
  - Version-compatibility warning when an ADBC type is used against a FastBCP binary that predates it.
  - Workflow tips and server instructions describe the ADBC types; `fastbcp_info` formats lists them as parquet-only.
  - FastBCP docs `1.0`, `1.1`, `1.2` added to doc search. 1.2 is served at `/latest/`, so a new `DOC_URL_VERSION_ALIASES` map rewrites the crawl URL.
- **MigratorXpress 0.7.0 / 0.7.1 support**: new registry entries and doc versions.
  - New `upgrade_migdb` option (0.7.0+) builds `--upgrade_migdb`, which upgrades an existing tracking DB in place to the per-run (`run_id`) metadata schema and exits. Only `auth_file` and `migration_db_auth_id` are needed; it cannot be combined with `task_list` or `resume`. A warning is emitted against pre-0.7.0 binaries.
  - The preview tool schema now lists the `project` run tag (0.6.30+), which was already supported but missing from the schema.
- **LakeXpress 0.4.5, 0.4.7, 0.4.8, 0.4.9, 0.4.10 support**: new registry entries (0.4.6 was never released). No CLI surface changes. The version detector handles the 0.4.9+ `LakeXpress X.Y.Z (build <date>)` output.

### Changed

- **MigratorXpress** source/target identifiers are now required by the validator rather than the JSON schema, so upgrade-only commands can omit them; normal migration runs still require them.

### Fixed

- **FastBCP enum values that the CLI rejects**: `bool_format` now uses the real values (`automatic`, `true/false`, `1/0`, `t/f` instead of `TrueFalse`/`OneZero`/`YesNo`); `parquet_compression` drops `Lzo` and adds `Brotli`/`Lz4Raw`; `log_level` adds `Verbose`.
- **FastBCP `fastbcp_info` formats** now lists the `gcs` storage target.

### Notes

- FastTransfer is unchanged: 0.17.0 is still the latest release (its ADBC work is only in a 0.17.1 release candidate).
- MigratorXpress 0.7.0 changes the tracking-DB schema; older tracking DBs are upgraded automatically on the first run, or on demand with `upgrade_migdb`.

## [0.3.3] - 2026-06-29

### Fixed

- **FastBCP command builder emitted flags the binary does not support**, producing invalid commands. The builder had been copied from FastTransfer and carried over flags that do not exist in FastBCP. Validated every emitted flag against the real FastBCP binary `--help` and source:
  - Dropped `--format` — FastBCP infers the output format from the `--fileoutput` extension; the builder now always emits `--fileoutput` so the chosen format is expressed.
  - Dropped `--storagetarget` — cloud output is driven by a cloud `--directory` URL plus `--cloudprofile`.
  - Dropped `--loadmode`, `--batchsize`, `--mapmethod` — these are FastTransfer-only flags.
  - Use the documented lowercase `--distributekeycolumn` (FastBCP rejects the camelCase form).
- **LakeXpress emitted `--env_name` on `sync`/`run`**, which the CLI rejects (`unrecognized arguments`). It is only valid on `config create` / `config list`, where it is still emitted.

### Changed

- **FastBCP tool schema** no longer advertises `load_mode`, `map_method`, `batch_size`, or `storage_target` as settable export options — they had no effect on the generated command. Removed the `LoadMode`/`MapMethod` enums; kept `StorageTarget` and `caps.storage_targets`, which back the read-only `fastbcp_info` workflow guidance and version capabilities.
- **FastTransfer command builder** normalized `--distributeKeyColumn` to the documented lowercase `--distributekeycolumn` (the binary accepts both as aliases; no behavior change). All other FastTransfer flags were verified correct.
- **MigratorXpress** verified against the real CLI — no changes needed.

### Notes

- All four command builders are now aligned with their respective real CLIs, each verified against the actual binary `--help`/source rather than by analogy. Full test suite: 595 passed.

## [0.3.2] - 2026-06-07

### Added

- **Structured tool output (`outputSchema` + `structuredContent`)**: The command-building, execution, and discovery tools now return machine-readable structured content alongside the human-readable markdown, so MCP clients can chain calls without scraping prose. Covered tools: `fastbcp_preview_export` / `fastbcp_execute_export`, `fasttransfer_preview_transfer` / `fasttransfer_execute_transfer`, `lakexpress_preview_command` / `lakexpress_execute_command`, `migratorxpress_preview_command` / `migratorxpress_execute_command`, `search_docs`, `arpe_get_status`, `arpe_quick_start`, and `arpe_release_notes`.
  - Preview tools return the built `command` (argv), `command_string`, masked `command_display`, `explanation`, and version `warnings` — the exact command can be handed straight to the matching execute tool.
  - Execute tools return `success`, `return_code`, `stdout`, `stderr`, and parsed `diagnostics`.
  - Every schema uses a permissive `status` discriminator (`ok`/`error`) so success, validation-error, and execution-error paths all conform.
- **Evaluation suite** (`evaluations/arpeio_eval.xml`): 10 independent, read-only, verifiable questions exercising tool selection, parallelism recommendations, capability lookups, and version gating, plus a guard test (`tests/test_evaluations.py`) that re-derives every answer from the registries so the answer key cannot silently drift.
- **MigratorXpress 0.6.33 / 0.6.34 support** and **LakeXpress 0.4.4 support**: New capability-registry entries (and doc-search version lists) so version detection resolves correctly. All three are supply-chain / CI / trial-mechanism releases with no new user-facing CLI surface.

### Changed

- **Shared structured-output helpers** (`src/base/structured.py`): `make_output_schema()` and `respond()` centralize the `(content, structured)` return contract; the server's global tool dispatcher now returns structured error content so `outputSchema`-bearing tools stay schema-valid even on unexpected errors.
- **Sharper tool guidance**: workflow/next-step text and parameter descriptions no longer reference tools removed in the 0.3.0 consolidation (e.g. `*_suggest_parallelism`, `*_list_formats`, `*_validate_connection`); they now point at the consolidated `*_info` actions and the preview tools, preventing failed tool calls.

### Notes

- MigratorXpress 0.6.33/0.6.34 and LakeXpress 0.4.4 add no new sources, targets, commands, parameters, or feature flags; only registry entries were added.

## [0.3.1] - 2026-05-15

### Added

- **FastBCP 0.32.4.0 support**: New version entry in the FastBCP capability registry. 0.32.x is an internal upgrade to Parquet.Net v6, an internal `rowgroupsize` setter, and S3-init retry/backoff — capability surface (sources, formats, parallelism methods, storage targets) is unchanged from 0.31.
- **FastTransfer 0.17.0.0 support**: New version entry. 0.17.0 is a `Program.Main()` refactor (six helper blocks extracted to `src/main/MainHelpers.*.cs`), DuckDB target perf improvements, and C# 14 / .NET 7 drop — capability surface unchanged from 0.16.
- **LakeXpress 0.4.1 / 0.4.2 / 0.4.3 support**: Three new version entries. All three are Teradata→Redshift schema-mapper fixes (NUMBER precision, Unicode CHAR, VARBYTE mapping, intervals/periods/XML/JSON/TIMETZ/TIMESTAMPTZ) — capability surface unchanged from 0.4.0.
- **MigratorXpress 0.6.27–0.6.32 support**: Six new version entries.
  - **0.6.30** introduces the `--project` CLI tag — now exposed as a new `project` parameter on `migratorxpress_preview_command` / `migratorxpress_execute_command`. The tag is validated client-side (`^[A-Za-z0-9_-]{1,64}$`) before the command is built.
  - **0.6.32** introduces PostgreSQL as a tracking-DB backend (`ds_type: postgres` on the migration-DB auth entry) — added to the `migration_db_types` capability set.
- **`log_db_auth_id` field on LakeXpress sync models**: `SyncParams`, `SyncExportParams`, and `SyncPublishParams` now accept `log_db_auth_id`, which is emitted as `--lxdb_auth_id <value>` on every `sync` / `sync[export]` / `sync[publish]` command. Required on LakeXpress 0.4.0+ (the local sync registry `~/.lakexpress/syncs.json` was removed in 0.4.0).

### Changed

- **LakeXpress `check_version_compatibility`**: Now emits a warning when a `sync`, `sync[export]`, or `sync[publish]` command is built against a 0.4.0+ binary and any of `-a` / `--lxdb_auth_id` / `--sync_id` is missing. A new `supports_sync_registry` capability flag (default `True`, set `False` on 0.4.x entries) tracks this gate.
- **MigratorXpress `check_version_compatibility`**: Now emits a warning when `--project` is used against a pre-0.6.30 binary, and when `migration_db_type='postgres'` is requested against a pre-0.6.32 binary.

### Notes

- FastBCP 0.32 and FastTransfer 0.17 are internal refactors with no new user-facing CLI surface; only the registry entries were added so version-detection resolves correctly.
- LakeXpress 0.4.1–0.4.3 are Teradata→Redshift mapping fixes and do not introduce new sources, publish targets, commands, or feature flags.

## [0.3.0] - 2026-04-16

### Changed

- **Tool consolidation (32 → 17 tools)**: Merged read-only advisory tools (`list_formats`, `suggest_parallelism`, `suggest_workflow`, `get_version`) into one `{product}_info` tool per product with an `action` enum parameter. Removed redundant `validate_connection` tools from FastBCP and FastTransfer (preview already validates parameters). Unified 4 per-product `*_release_notes` tools into a single `arpe_release_notes` tool with a `product` parameter.
- **Auto-parallelism in preview tools**: `fastbcp_preview_export` and `fasttransfer_preview_transfer` now auto-suggest a parallelism method when none is specified, based on the source database type. The suggestion and rationale are included in the preview output. Users can override by specifying explicit `method` and `degree`.
- **Streamlined workflow**: Default workflow reduced from 4 steps (validate → suggest → preview → execute) to 2-3 steps (optional info → preview → execute). MCP instructions updated accordingly.

### Added

- **MCP Prompts**: 5 guided workflow prompts (`export-table`, `transfer-data`, `lakehouse-pipeline`, `migrate-database`, `troubleshoot`) that appear as conversation starters in Claude Desktop, Cursor, and other clients supporting MCP prompts.
- **MCP Resources**: 4 static capability resources (`fastbcp-formats`, `fasttransfer-combinations`, `lakexpress-capabilities`, `migratorxpress-capabilities`) exposed as JSON. Clients that support MCP resources can prefetch these without a tool call.

### Fixed

- `server.json` version now stays in sync with `pyproject.toml`.

## [0.2.0] - 2026-04-15

### Added

- **FastBCP 0.31 support**: New version entry in the FastBCP capability registry. 0.31 is an internal Parquet schema-precision improvement (`GetSchemaTable` replaces `GetColumnSchema`); capability surface is unchanged from 0.30. Doc-search index now crawls the 0.31 release-notes page.
- **LakeXpress 0.4 support**: New version entry. Adds **Teradata** as a supported source database (`teradata`) and **Amazon Redshift** as a publish target (`redshift`, with `--publish_method internal|external`). `check_version_compatibility` now warns when these are requested against a pre-0.4 binary.
- **Per-product release-notes tools**: New `fastbcp_release_notes`, `fasttransfer_release_notes`, `lakexpress_release_notes`, and `migratorxpress_release_notes` tools. Each returns release-notes chunks from the local docs cache, optionally filtered by version (e.g. `version="0.31"`). Tool count rises from 28 to 32.
- **Shared helper `SearchEngine.get_release_notes`**: Filters indexed chunks by `release-notes` URL path for a given product, with automatic newest-version selection when no version is provided.

### Changed

- **LakeXpress subcommand rename (`logdb` → `lxdb`)**: The 0.4.0 CLI renamed the metadata-database subcommand group. `lakexpress_preview_command` now emits `lxdb init`, `lxdb drop`, `lxdb truncate`, `lxdb locks`, and `lxdb release-locks`. Legacy `logdb_*` `command_type` values are still accepted and transparently route to the new `lxdb_*` builders so existing agent scripts keep working.
- **LakeXpress auth-id flag rename (`--log_db_auth_id` → `--lxdb_auth_id`)**: All emitted commands use the new flag name regardless of which legacy alias was requested.
- **`suggest_workflow` and `get_supported_capabilities` (LakeXpress)**: Updated to list Teradata as a source, Redshift as a publish target, and to show `lxdb init` + `--lxdb_auth_id` in all example commands. Marks `run` as legacy in 0.4.0+.
- **MCP instructions**: New "LakeXpress 0.4.0+ notes" section covering the subcommand rename, the flag rename, Teradata, and Redshift internal vs external publishing. Recommended-workflow section now mentions the `*_release_notes` tools.
- **`arpe_quick_start` keyword routing**: Adds `teradata` to LakeXpress keywords; updates the LakeXpress workflow text to reference `lxdb_init` and `lxdb_auth_id`.

## [0.1.4] - 2026-03-30

### Changed

- **LakeXpress parallelism guidance**: Added explicit documentation at multiple layers (MCP instructions, tool schemas, workflow output) clarifying that LakeXpress configures parallelism via `--fastbcp_p` and `--fastbcp_table_config`, not via non-existent `--parallelmethod`/`--parallelkey` flags. Prevents AI assistants from hallucinating CLI arguments.
- **Command-builder mode messaging**: Reframed status output and tool descriptions to present command-builder mode as the normal fully functional default, not a problem. AI assistants previously misinterpreted "execution not available" as an error requiring user action.

## [0.1.3] - 2026-03-29

### Added

- **MCP instructions field**: Rich `instructions` string sent to AI clients on connect, covering tool selection, parallelism methods, `--paralleldegree` convention, `--merge` trade-off, and recommended workflow sequence.
- **`search_docs` tool**: BM25 full-text search over all arpe.io documentation sites and blog. Indexes are cached locally (`~/.cache/arpeio-mcp/`) and refreshed in the background on server startup. (28 tools total, up from 27.)
- **CLI error diagnostics**: Execute tools now pattern-match known CLI errors (connection refused, license issues, OOM, permission denied, authentication failures, etc.) and return actionable remediation steps instead of generic troubleshooting.
- **`FASTTRANSFER_DIR_PATH` environment variable**: Auto-fills the FastTransfer directory path into MigratorXpress commands, mirroring `FASTBCP_DIR_PATH` for LakeXpress.
- New dependencies: `rank-bm25`, `beautifulsoup4`, `httpx`.

### Changed

- **`arpe_quick_start` tool**: Now accepts a `use_case` parameter (plain English description) and auto-detects the right tool via keyword matching. The `product` parameter is kept as an optional override for backward compatibility.
- **`suggest_parallelism` tools** (FastBCP, FastTransfer): Return a single opinionated recommendation with a suggested `--paralleldegree` value and the next tool to call, instead of listing all available methods.
- **All tool descriptions** (27 tools): Rewritten to answer three questions — when should the AI call this tool, what does it NOT do, and what must be true before calling it.
- **Parameter schemas**: Added enums to `source_type`, `output_format`, `storage_target` in suggest/workflow tools. Enhanced descriptions for `method` (per-method guidance), `degree` (0/negative/positive semantics), `merge` (speed vs single-file trade-off), `load_mode`, and other parameters.

### Fixed

- README now lists all 28 tools and documents `FASTTRANSFER_DIR_PATH`.

## [0.1.2] - 2026-03-16

### Added

- MCP tool annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`) on all tools.
- `arpe_quick_start` and `arpe_get_status` meta-tools.
- `os_type` parameter for platform-specific command formatting.
- Workflow context and error guidance in tool responses.
- PyPI version and license badges in README.
- Platform-specific MCP setup instructions (ChatGPT, Claude, Cursor, Gemini CLI, VS Code, Windsurf, etc.).
