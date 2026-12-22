"""FastBCP 1.9.0: IBM Informix (adbc_informix), odbc on an Informix server,
Random / RangeId keep the rows with a NULL key, the backup_mssql log events
with a WHERE and their summary."""

import jsonschema
import pytest
from pydantic import ValidationError

from src.adbc.drivers import driver_for_fastbcp_type
from src.adbc.tools import create_tools as create_adbc_tools
from src.base.version_detector import ToolVersion
from src.doc_search.cache import best_version_for
from src.doc_search.doc_versions import FASTBCP_DOC_VERSIONS
from src.fastbcp.command_builder import CommandBuilder, get_supported_formats
from src.fastbcp.tools import PREVIEW_OUTPUT_SCHEMA, create_tools
from src.fastbcp.validators import (
    ADBC_TYPES,
    PARQUET_ONLY_TYPES,
    ExportRequest,
    ParallelismMethod,
    SourceConnectionConfig,
    SourceConnectionType,
)
from src.fastbcp.version import ADBC_MIN_VERSIONS, VERSION_REGISTRY, check_version_compatibility
from src.instructions import INSTRUCTIONS as SERVER_INSTRUCTIONS

NEW_FLAGS = (
    "parallel_keys_keep_null_rows",
    "supports_random_hana_ntile_mysql",
    "supports_odbc_informix",
    "supports_backup_mssql_log_events_filter",
)


def _informix(**over):
    source = {
        "type": "adbc_informix",
        "server": "ifxhost:9089",
        "database": "stores",
        "schema": "informix",
        "table": "orders",
        "user": "informix",
        "password": "<pw>",
    }
    source.update(over)
    return {k: v for k, v in source.items() if v is not None}


def _events(query="SELECT * FROM arpemsbackup.log_events", **over):
    source = {
        "type": "backup_mssql",
        "server": "/var/opt/mssql/backup",
        "database": "erp_full.bak",
        "query": query,
    }
    source.update(over)
    return {k: v for k, v in source.items() if v is not None}


def _request(source=None, fmt="parquet", options=None):
    return ExportRequest(
        source=source or _informix(),
        output={"format": fmt, "directory": "/out"},
        options=options or {},
    )


def _params(source=None, fmt="parquet", options=None):
    return {
        "source": source or _informix(),
        "output": {"format": fmt, "directory": "/out"},
        "options": options or {},
    }


def _builder(version=None):
    builder = CommandBuilder("/nonexistent/FastBCP")
    if version:
        detector = builder.version_detector
        detector._detected_version = ToolVersion.parse(version)
        detector._detection_done = True
    return builder


def _handler(version=None):
    return create_tools(
        _builder(version),
        {"timeout": 60, "log_dir": None, "path": "/nonexistent/FastBCP"},
    )


def _text(result):
    content = result[0] if isinstance(result, tuple) else result
    return "\n".join(c.text for c in content)


def _errors(exc_info):
    return " | ".join(str(e["msg"]) for e in exc_info.value.errors())


def _value(command, flag):
    return command[command.index(flag) + 1]


def _warnings(params, version):
    return check_version_compatibility(
        params, VERSION_REGISTRY[version], ToolVersion.parse(version)
    )


class TestRegistry:
    def test_latest_is_190(self):
        latest = max(VERSION_REGISTRY, key=lambda v: tuple(int(x) for x in v.split(".")))
        assert latest == "1.9.0.0"

    def test_no_entry_for_the_release_candidates(self):
        """1.8.2 went out as release candidates only."""
        assert "1.8.2.0" not in VERSION_REGISTRY

    def test_adds_adbc_informix_only(self):
        old, new = VERSION_REGISTRY["1.8.1.0"], VERSION_REGISTRY["1.9.0.0"]
        assert new.source_types - old.source_types == {"adbc_informix"}
        assert new.parallelism_methods == old.parallelism_methods
        assert new.output_formats == old.output_formats

    @pytest.mark.parametrize("version,expected", [("1.8.1.0", False), ("1.9.0.0", True)])
    def test_flags(self, version, expected):
        caps = _builder(version).get_version()["capabilities"]
        for flag in NEW_FLAGS:
            assert caps[flag] is expected, flag
        assert ("adbc_informix" in caps["source_types"]) is expected

    def test_an_undetected_binary_gets_190(self):
        assert _builder().version_detector.capabilities is VERSION_REGISTRY["1.9.0.0"]

    def test_190_binary_is_detected(self):
        builder = _builder("1.9.0.0")
        assert builder.version_detector.capabilities is VERSION_REGISTRY["1.9.0.0"]


class TestAdbcInformix:
    def test_connection_type(self):
        assert SourceConnectionType("ADBC_Informix") == SourceConnectionType.ADBC_INFORMIX
        assert "adbc_informix" in ADBC_TYPES and "adbc_informix" in PARQUET_ONLY_TYPES
        assert ADBC_MIN_VERSIONS["adbc_informix"] == "1.9.0.0"

    def test_driver(self):
        drv = driver_for_fastbcp_type("adbc_informix")
        assert drv.name == "ArpeInformix" and drv.fastbcp_min_version == "1.9"

    def test_command_line(self):
        command = _builder().build_command(_request(options={
            "method": "RangeId", "distribute_key_column": "o_orderkey", "degree": 8}))
        assert command[1:] == [
            "--sourceconnectiontype", "adbc_informix",
            "--sourceserver", "ifxhost:9089",
            "--sourceuser", "informix",
            "--sourcepassword", "<pw>",
            "--sourcedatabase", "stores",
            "--sourceschema", "informix",
            "--sourcetable", "orders",
            "--fileoutput", "output.parquet",
            "--directory", "/out",
            "--parallelmethod", "RangeId",
            "--distributekeycolumn", "o_orderkey",
            "--paralleldegree", "8",
        ]

    def test_tls_in_the_connection_string(self):
        source = _informix(server=None, user=None, password=None, connect_string=(
            "Server=ifxhost:9091;Database=stores;User ID=informix;Password=<pw>;"
            "SSL Mode=verify-full;SSL Root Cert=/path/ca.pem"))
        command = _builder().build_command(_request(source))
        assert "SSL Mode=verify-full" in _value(command, "--sourceconnectstring")
        assert "--sourceconnectstring" in command and "******" in _builder().format_command_display(
            command, mask=True)

    @pytest.mark.parametrize("fmt", ["csv", "tsv", "json", "bson", "xlsx", "binary"])
    def test_parquet_only(self, fmt):
        with pytest.raises(ValidationError) as exc:
            _request(fmt=fmt)
        assert "'adbc_informix' only supports parquet output" in _errors(exc)
        assert "'odbc'" in _errors(exc)

    def test_trusted_auth_refused(self):
        with pytest.raises(ValidationError) as exc:
            SourceConnectionConfig(**_informix(user=None, password=None, trusted_auth=True))
        assert "-C adbc_informix does not support trusted (-A) authentication" in _errors(exc)

    def test_database_required(self):
        with pytest.raises(ValidationError) as exc:
            SourceConnectionConfig(**_informix(database=" "))
        assert "-C adbc_informix needs the database name" in _errors(exc)

    @pytest.mark.parametrize("method", ["Physical", "Ctid", "Rowid", "Physloc", "NZDataSlice"])
    def test_physical_methods_refused(self, method):
        with pytest.raises(ValidationError) as exc:
            _request(options={"method": method, "degree": 4})
        assert f"Method '{method}' only works with" in _errors(exc)

    @pytest.mark.parametrize("method,key", [
        ("None", None), ("Random", "o_orderkey"), ("DataDriven", "o_orderstatus"),
        ("RangeId", "o_orderkey"), ("Ntile", "o_orderkey"), ("Timepartition", "o_orderdate"),
    ])
    def test_methods_accepted(self, method, key):
        options = {"method": method, "degree": 4, **({"distribute_key_column": key} if key else {})}
        request = _request(options=options)
        assert request.options.method == ParallelismMethod(method)
        assert _warnings(_params(options=options), "1.9.0.0") == []

    def test_dbpartition_falls_back_to_none_with_a_warning(self):
        options = {"method": "DBPartition", "degree": 4}
        assert _request(options=options).options.method == ParallelismMethod.DB_PARTITION
        warnings = _warnings(_params(options=options), "1.9.0.0")
        assert len(warnings) == 1
        assert "falls back to method None" in warnings[0] and "adbc_informix" in warnings[0]

    def test_dbpartition_still_needs_schema_and_table(self):
        with pytest.raises(ValidationError) as exc:
            _request(_informix(schema=None, table=None, query="SELECT FIRST 10 * FROM orders"),
                     options={"method": "DBPartition"})
        assert "requires both 'schema' and 'table'" in _errors(exc)

    def test_informix_query_forms_are_passed_through(self):
        query = "SELECT SKIP 10 FIRST 100 * FROM orders"
        command = _builder().build_command(_request(_informix(schema=None, table=None, query=query)))
        assert _value(command, "--query") == query

    def test_gated_on_181(self):
        warnings = _warnings(_params(), "1.8.1.0")
        assert warnings == [
            "Connection type 'adbc_informix' requires FastBCP 1.9.0.0+, "
            "but detected version is 1.8.1.0"
        ]
        assert _warnings(_params(), "1.9.0.0") == []

    @pytest.mark.asyncio
    async def test_preview(self):
        _, handler = _handler("1.9.0.0")
        _content, structured = await handler("fastbcp_preview_export", {
            "source": _informix(), "output": {"format": "parquet", "directory": "/out"},
            "options": {"method": "Ntile", "distribute_key_column": "o_orderkey", "degree": 0},
        })
        assert structured["status"] == "ok", structured
        assert structured["warnings"] == []
        assert _value(structured["command"], "--sourceconnectiontype") == "adbc_informix"
        jsonschema.validate(structured, PREVIEW_OUTPUT_SCHEMA)

    @pytest.mark.asyncio
    async def test_preview_warns_on_an_older_binary(self):
        _, handler = _handler("1.8.1.0")
        _content, structured = await handler("fastbcp_preview_export", {
            "source": _informix(), "output": {"format": "parquet", "directory": "/out"},
            "options": {"method": "None", "degree": 2},
        })
        assert structured["status"] == "ok", structured
        assert any("requires FastBCP 1.9.0.0+" in w for w in structured["warnings"])

    @pytest.mark.asyncio
    async def test_preview_refuses_csv(self):
        _, handler = _handler("1.9.0.0")
        _content, structured = await handler("fastbcp_preview_export", {
            "source": _informix(), "output": {"format": "csv", "directory": "/out"},
        })
        assert structured["status"] == "error"


class TestParallelKeys:
    @pytest.mark.parametrize("method,lost", [("Random", "or a negative key"), ("RangeId", None)])
    def test_rows_lost_before_190(self, method, lost):
        params = _params({"type": "pgsql", "server": "h", "database": "d", "table": "t",
                          "user": "u", "password": "p"},
                         options={"method": method, "distribute_key_column": "id", "degree": 4})
        warnings = _warnings(params, "1.8.1.0")
        assert len(warnings) == 1 and "NULL key" in warnings[0] and method in warnings[0]
        assert (lost in warnings[0]) if lost else ("negative" not in warnings[0])
        assert _warnings(params, "1.9.0.0") == []

    @pytest.mark.parametrize("source_type,method,needle", [
        ("hana", "Random", "SAP HANA"), ("mysql", "Ntile", "MySQL")])
    def test_engines_that_failed_before_190(self, source_type, method, needle):
        params = _params({"type": source_type, "server": "h", "database": "d", "table": "t",
                          "user": "u", "password": "p"},
                         options={"method": method, "distribute_key_column": "id", "degree": 4})
        assert any(needle in w and "fails" in w for w in _warnings(params, "1.8.1.0"))
        assert _warnings(params, "1.9.0.0") == []

    def test_ntile_elsewhere_is_not_warned(self):
        params = _params({"type": "pgsql", "server": "h", "database": "d", "table": "t",
                          "user": "u", "password": "p"},
                         options={"method": "Ntile", "distribute_key_column": "id", "degree": 4})
        assert _warnings(params, "1.8.1.0") == []


class TestLogEvents:
    @pytest.mark.parametrize("query", [
        "SELECT * FROM arpemsbackup.log_events",
        "SELECT * FROM arpemsbackup.log_events_summary",
        "SELECT * FROM arpemsbackup.log_events WHERE commit_time >= '2026-12-01T00:00:00'",
        "select action, table_name from arpemsbackup.log_events "
        "where commit_time between '2026-12-01' and '2026-12-02' and action = 'DELETE'",
        "SELECT * FROM arpemsbackup.log_events WHERE action IN ('DELETE', 'TRUNCATE') "
        "AND schema_name = 'dbo' AND object_id = 1977058079",
    ])
    def test_accepted(self, query):
        command = _builder().build_command(_request(_events(query)))
        assert _value(command, "--query") == query

    @pytest.mark.parametrize("query", [
        "SELECT * FROM arpemsbackup.log_events WHERE rows > 10",
        "SELECT * FROM arpemsbackup.log_events WHERE action LIKE 'DEL%'",
        "SELECT * FROM arpemsbackup.log_events WHERE action = 'DELETE' OR action = 'TRUNCATE'",
        "SELECT * FROM arpemsbackup.log_events WHERE commit_time IN ('2026-12-01')",
    ])
    def test_where_outside_the_driver_form_is_refused(self, query):
        with pytest.raises(ValidationError) as exc:
            _request(_events(query))
        assert "a WHERE is read on arpemsbackup.log_events only" in _errors(exc)

    @pytest.mark.parametrize("query", [
        "SELECT * FROM arpemsbackup.log_events_summary WHERE action = 'DELETE'",
        "SELECT * FROM dbo.orders WHERE id > 1",
    ])
    def test_no_where_on_other_backup_queries(self, query):
        with pytest.raises(ValidationError) as exc:
            _request(_events(query))
        assert "'query' is limited to" in _errors(exc)

    def test_events_without_where_are_not_gated(self):
        """log_events itself is read by FastBCP 1.8.1 (ArpeMSBackup 0.10)."""
        assert _warnings(_params(_events()), "1.8.1.0") == []

    @pytest.mark.parametrize("source,needle", [
        (_events("SELECT * FROM arpemsbackup.log_events WHERE action = 'DELETE'"), "A WHERE"),
        (_events("SELECT * FROM arpemsbackup.log_events_summary"), "log_events_summary"),
        (_events(database="erp_full.bak;erp_log_1.trn"), "log backups (.trn)"),
    ])
    def test_new_forms_warn_before_190(self, source, needle):
        warnings = _warnings(_params(source), "1.8.1.0")
        assert any(needle in w and "1.9.0.0+" in w for w in warnings), warnings
        assert not any("1.9.0.0+" in w for w in _warnings(_params(source), "1.9.0.0"))


class TestDescriptions:
    def _props(self):
        tools, _ = _handler()
        return next(t for t in tools if t.name == "fastbcp_preview_export").inputSchema["properties"]

    def test_schema(self):
        props = self._props()
        source = props["source"]["properties"]
        assert "adbc_informix" in source["type"]["enum"]
        assert "'adbc_informix' (1.9+" in source["type"]["description"]
        assert "port 9089 by default" in source["server"]["description"]
        assert "adbc_informix" in source["database"]["description"]
        assert "adbc_informix" in source["trusted_auth"]["description"]
        assert "SKIP n" in source["query"]["description"]
        assert "arpemsbackup.log_events_summary" in source["query"]["description"]
        method = props["options"]["properties"]["method"]["description"]
        assert "NULL key" in method and "integer key" in method
        assert "Informix" in method
        assert "integer" in props["options"]["properties"]["distribute_key_column"]["description"]

    def test_formats(self):
        sources = get_supported_formats()["Database Sources"]
        assert any("adbc_informix 1.9+" in name for name in sources)

    @pytest.mark.asyncio
    async def test_workflow(self):
        _, handler = _handler()

        async def workflow(source_type):
            return _text(await handler("fastbcp_info", {
                "action": "workflow", "source_type": source_type, "output_format": "parquet"}))

        text = await workflow("adbc_informix")
        for needle in ("ArpeInformix ADBC driver", "9089", "drsocssl", "SKIP n",
                       "DBPartition falls back", "FASTBCP_SOURCE_STRICT_SECURITY"):
            assert needle in text, needle
        text = await workflow("odbc")
        assert "Patch2=15" in text and "adbc_informix" in text
        assert "WHERE" in await workflow("backup_mssql")

    @pytest.mark.asyncio
    async def test_version_lists_the_new_flags(self):
        _, handler = _handler("1.9.0.0")
        text = _text(await handler("fastbcp_info", {"action": "version"}))
        assert "`adbc_informix`" in text
        assert "- Log Events WHERE and Summary (backup_mssql): Yes" in text
        assert "- Random / RangeId keep NULL-key rows: Yes" in text
        assert "- odbc on an Informix server: Yes" in text

    def test_instructions(self):
        flat = " ".join(SERVER_INSTRUCTIONS.split())
        assert "## FastBCP 1.9 notes" in SERVER_INSTRUCTIONS
        section = " ".join(
            SERVER_INSTRUCTIONS.split("## FastBCP 1.9 notes")[1].split("\n## ")[0].split())
        for needle in ("adbc_informix", "drsoctcp", "Patch2=15", "NULL key",
                       "decimal(38,18)", "log_events_summary", "ArpeInformix 0.3.1",
                       "ArpeMSBackup 0.13.0"):
            assert needle in section, needle
        assert "| `arpeinformix` | 0.3.1 | `adbc_informix` |" in flat
        assert "none for Informix" not in flat
        # FastTransfer is still said to have no Informix type
        assert "FastTransfer has none" in flat

    @pytest.mark.asyncio
    async def test_adbc_info(self):
        tools, handler = create_adbc_tools()
        assert "ArpeInformix excepted" not in tools[0].description
        assert "adbc_informix" in tools[0].description
        content, _ = await handler("adbc_info", {})
        assert "`adbc_informix` (1.9+)" in content[0].text


class TestDocVersions:
    @pytest.mark.parametrize("detected,expected", [("1.9.0.0", "1.8"), (None, "1.8")])
    def test_19_docs_not_published_yet(self, detected, expected):
        """The 1.9 docs are not at /latest/ yet: a 1.9 binary gets the 1.8 pages."""
        assert best_version_for("fastbcp", detected, FASTBCP_DOC_VERSIONS) == expected
