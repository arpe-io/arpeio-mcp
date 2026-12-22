"""FastBCP 1.8.1: secret references, backup_mssql at a point in time, --merge
refused for Parquet, JSON and Excel, TLS profiles, docs of the 1.8 series."""

from unittest.mock import Mock, patch

import jsonschema
import pytest
from pydantic import ValidationError

from src.base.command_line import join_command, parse_command
from src.base.version_detector import ToolVersion
from src.doc_search.cache import best_version_for
from src.doc_search.doc_versions import (
    DOC_URL_VERSION_ALIASES,
    DOC_URLS,
    FASTBCP_DOC_VERSIONS,
)
from src.fastbcp.command_builder import CommandBuilder
from src.fastbcp.tools import PREVIEW_OUTPUT_SCHEMA, create_tools
from src.fastbcp.validators import ExportRequest, SourceConnectionConfig
from src.fastbcp.version import VERSION_REGISTRY, check_version_compatibility
from src.instructions import INSTRUCTIONS as SERVER_INSTRUCTIONS

REFERENCE = "{secret:wincred:DWH_reader}"
ASOF_QUERY = "SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)"


def _source(**over):
    source = {
        "type": "pgsql",
        "server": "localhost:5432",
        "database": "erp",
        "schema": "public",
        "table": "orders",
        "user": "reader",
        "password": REFERENCE,
    }
    source.update(over)
    return {k: v for k, v in source.items() if v is not None}


def _backup(**over):
    source = {
        "type": "backup_mssql",
        "server": "/var/opt/mssql/backup",
        "database": "erp_full.bak;erp_log_*.trn",
        "query": ASOF_QUERY,
    }
    source.update(over)
    return {k: v for k, v in source.items() if v is not None}


def _request(source=None, fmt="parquet", options=None, **output):
    return ExportRequest(
        source=source or _source(),
        output={"format": fmt, "directory": "/tmp/out", **output},
        options=options or {},
    )


def _params(source=None, fmt="parquet", options=None, **output):
    return {
        "source": source or _source(password="plain"),
        "output": {"format": fmt, "directory": "/tmp/out", **output},
        "options": options or {},
    }


def _builder(version=None):
    builder = CommandBuilder("/nonexistent/FastBCP")
    if version:
        detector = builder.version_detector
        detector._detected_version = ToolVersion.parse(version)
        detector._detection_done = True
    return builder


def _handler(version=None, builder=None):
    return create_tools(
        builder or _builder(version),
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
    def test_181_is_registered(self):
        """1.8.1 was the latest known version until 1.9.0 (see test_v190)."""
        assert "1.8.1.0" in VERSION_REGISTRY

    def test_no_entry_for_versions_that_were_never_released(self):
        assert "1.7.6.0" not in VERSION_REGISTRY
        assert "1.8.0.0" not in VERSION_REGISTRY

    @pytest.mark.parametrize("version,expected", [("1.7.5.0", False), ("1.8.1.0", True)])
    def test_flags(self, version, expected):
        caps = _builder(version).get_version()["capabilities"]
        for flag in (
            "supports_secret_references",
            "supports_backup_mssql_point_in_time",
            "supports_tls_profiles",
            "refuses_merge_parquet_json_xlsx",
        ):
            assert caps[flag] is expected, flag

    def test_same_connection_types_and_methods_as_175(self):
        old, new = VERSION_REGISTRY["1.7.5.0"], VERSION_REGISTRY["1.8.1.0"]
        assert new.source_types == old.source_types
        assert new.parallelism_methods == old.parallelism_methods


class TestSecretReferences:
    def test_reference_is_sent_and_shown(self):
        builder = _builder()
        command = builder.build_command(_request())
        assert _value(command, "--sourcepassword") == REFERENCE
        assert REFERENCE in builder.format_command_display(command, mask=True)
        assert parse_command(join_command(command)) == command

    def test_short_password_flag_is_masked(self):
        assert _builder().mask_password(["FastBCP", "-X", "S3cr3t!"])[2] == "******"
        assert _builder().mask_password(["FastBCP", "-X", REFERENCE])[2] == REFERENCE

    def test_plain_password_and_connect_string_stay_masked(self):
        builder = _builder()
        command = builder.build_command(_request(_source(password="S3cr3t!")))
        assert "S3cr3t!" not in builder.format_command_display(command, mask=True)
        assert builder.mask_password(
            ["FastBCP", "--sourceconnectstring", f"Server=x;User ID=u;Password={REFERENCE}"]
        )[2] == "******"

    @pytest.mark.parametrize(
        "source",
        [
            {"type": "mssql", "database": "erp", "connect_string": "Server=x", "password": REFERENCE},
            # a plain password is only ignored there, a reference is refused
            {"type": "backup_mssql", "server": "/backup", "database": "a.bak",
             "connect_string": "adbc.arpemsbackup.restore_log=true", "password": REFERENCE},
        ],
    )
    def test_reference_in_password_with_connect_string_is_refused(self, source):
        with pytest.raises(ValidationError) as exc:
            SourceConnectionConfig(**source)
        assert "password is not used with connect_string" in _errors(exc)
        assert "Put the reference in the connect_string" in _errors(exc)

    def test_plain_password_next_to_backup_driver_options_is_still_accepted(self):
        SourceConnectionConfig(
            type="backup_mssql", server="/backup", database="a.bak", user="/k.pvk",
            password="KeyPassword", connect_string="adbc.arpemsbackup.restore_log=true",
        )

    @pytest.mark.parametrize(
        "source,where",
        [
            (_source(), "source password"),
            (_source(type="adbc_pgsql", server=None, user=None, password=None,
                     connect_string="uri=postgresql://reader:{secret:file:erp}@localhost:5432/erp"),
             "source connect_string"),
        ],
    )
    def test_warning_before_181(self, source, where):
        warnings = _warnings(_params(source), "1.7.5.0")
        assert any(where in w and "1.8.1.0+" in w and "literally" in w for w in warnings)
        assert _warnings(_params(source), "1.8.1.0") == []

    def test_oracle_native_quote_limit(self):
        warnings = _warnings(_params(_source(type="oraodp")), "1.8.1.0")
        assert len(warnings) == 1 and "single and a double quote" in warnings[0]

    @pytest.mark.asyncio
    async def test_preview_note_and_wincred_on_linux(self):
        _, handler = _handler("1.8.1.0")
        args = {"source": _source(), "output": {"format": "parquet", "directory": "/tmp/o"}}
        content, structured = await handler("fastbcp_preview_export", {**args, "os_type": "linux"})
        assert structured["status"] == "ok", structured
        assert "**Secret references**" in _text(content) and "single quotes" in _text(content)
        assert any("wincred" in w and "Windows only" in w for w in structured["warnings"])
        jsonschema.validate(structured, PREVIEW_OUTPUT_SCHEMA)
        _content, structured = await handler("fastbcp_preview_export", {**args, "os_type": "windows"})
        assert structured["warnings"] == []

    @pytest.mark.asyncio
    async def test_execute_passes_the_reference_unchanged(self):
        builder = _builder()
        _, handler = _handler(builder=builder)
        _content, preview = await handler("fastbcp_preview_export", {
            "source": _source(password="{secret:keepass:Databases/Production/DWH reader}"),
            "output": {"format": "parquet", "directory": "/tmp/o"},
        })
        builder._preview_only = False
        run = Mock(return_value=Mock(returncode=0, stdout="ok", stderr=""))
        with patch("src.base.command_builder.subprocess.run", run):
            await handler("fastbcp_execute_export", {
                "command": preview["command_string"], "confirmation": True,
            })
        argv = run.call_args[0][0]
        assert _value(argv, "--sourcepassword") == "{secret:keepass:Databases/Production/DWH reader}"


class TestPointInTime:
    @pytest.mark.parametrize("method", ["None", "Physical"])
    def test_clause_is_accepted_and_kept(self, method):
        """Both methods take a query on a backup source: the driver slices the table."""
        command = _builder().build_command(_request(_backup(), options={"method": method, "degree": 4}))
        assert _value(command, "--query") == ASOF_QUERY
        assert _value(command, "--parallelmethod") == method

    def test_lsn_form(self):
        _request(_backup(query="SELECT id FROM orders ASOF(lsn:0000002E:00000191:0001)"))

    @pytest.mark.parametrize(
        "source,message",
        [
            (_backup(query="SELECT * FROM dbo.orders ASOF(2026-12-07)"), "ASOF takes lsn:<lsn> or ts:"),
            (_backup(query="SELECT * FROM dbo.a ASOF(ts:1) UNION SELECT * FROM dbo.b ASOF(ts:2)"), "more than once"),
            (_backup(query="SELECT * FROM dbo.orders WHERE id > 1 ASOF(ts:2026-12-07T10:15:00)"),
             "'query' is limited to"),
            (_backup(connect_string="adbc.arpemsbackup.restore_point=lsn:0000002E:00000191:0001"),
             "give the point once"),
            (_backup(connect_string="adbc.arpemsbackup.restore_log=false"), "restore_log=false"),
            ({"type": "backup_rman", "server": "/backup/rman", "database": "full_*",
              "query": "SELECT * FROM SALES.ORDERS ASOF(ts:2026-12-07T10:15:00)"},
             "backup_mssql only, not backup_rman"),
        ],
    )
    def test_refused(self, source, message):
        with pytest.raises(ValidationError) as exc:
            _request(source)
        assert message in _errors(exc)

    def test_restore_point_is_reported_as_written(self):
        with pytest.raises(ValidationError) as exc:
            _request(_backup(connect_string="adbc.arpemsbackup.restore_point=lsn:0000002E:00000191:0001"))
        assert "restore_point=lsn:0000002E:00000191:0001" in _errors(exc)

    def test_database_source_only_warns(self):
        """FastBCP leaves the clause in the SQL of a database source: it does not refuse it."""
        source = _source(type="mssql", password="p", schema=None, table=None, query=ASOF_QUERY)
        _request(source)
        warnings = _warnings(_params(source), "1.8.1.0")
        assert len(warnings) == 1 and "backup_mssql only" in warnings[0]

    def test_warnings(self):
        old = _warnings(_params(_backup()), "1.7.5.0")
        assert any("ASOF(ts:2026-12-07T10:15:00)" in w and "1.8.1.0+" in w for w in old)
        point = _backup(query=None, schema="dbo", table="orders",
                        connect_string="adbc.arpemsbackup.restore_point=ts:2026-12-07T10:15:00")
        assert any("restore_point=ts:2026-12-07T10:15:00" in w for w in _warnings(_params(point), "1.7.5.0"))
        assert _warnings(_params(_backup()), "1.8.1.0") == []
        no_logs = _warnings(_params(_backup(database="erp_full.bak")), "1.8.1.0")
        assert len(no_logs) == 1 and "log backups" in no_logs[0]

    def test_open_pattern_can_match_log_backups(self):
        assert _warnings(_params(_backup(database="*")), "1.8.1.0") == []
        assert len(_warnings(_params(_backup(database="*.bak")), "1.8.1.0")) == 1

    def test_log_backups_in_the_driver_options_count(self):
        source = _backup(server=None, database="", connect_string=(
            'adbc.arpemsbackup.path=/b;adbc.arpemsbackup.file="full.bak;log_1.trn"'))
        assert _warnings(_params(source), "1.8.1.0") == []

    @pytest.mark.asyncio
    async def test_preview_suggests_physical_and_names_the_point(self):
        _, handler = _handler("1.8.1.0")
        _content, structured = await handler("fastbcp_preview_export", {
            "source": _backup(), "output": {"format": "parquet", "directory": "/tmp/o"},
        })
        assert structured["status"] == "ok", structured
        assert structured["auto_parallelism"] == "Physical"
        assert "as it was at ts:2026-12-07T10:15:00" in structured["explanation"]
        assert "end of the last one" not in structured["explanation"]


class TestMerge:
    def test_merge_is_sent_with_its_value(self):
        """--merge is a boolean option with a value: alone, FastBCP stops on it."""
        command = _builder().build_command(_request(fmt="csv", merge=True))
        assert _value(command, "--merge") == "true"
        assert "--merge" not in _builder().build_command(_request(fmt="csv"))

    @pytest.mark.parametrize("fmt", ["parquet", "json", "xlsx"])
    def test_warns_from_181(self, fmt):
        warnings = _warnings(_params(fmt=fmt, merge=True), "1.8.1.0")
        assert len(warnings) == 1 and f".{fmt}" in warnings[0] and "exit code 1" in warnings[0]
        assert _warnings(_params(fmt=fmt, merge=True), "1.7.5.0") == []

    @pytest.mark.parametrize("fmt", ["csv", "tsv", "bson", "binary"])
    def test_other_formats_merge(self, fmt):
        assert _warnings(_params(fmt=fmt, merge=True), "1.8.1.0") == []

    def test_the_extension_of_the_file_decides(self):
        assert _warnings(_params(fmt="csv", merge=True, file_output="orders.JSON"), "1.8.1.0")
        assert not _warnings(_params(fmt="json", merge=True, file_output="orders.csv"), "1.8.1.0")

    @pytest.mark.parametrize("version", ["1.7.5.0", "1.8.1.0"])
    def test_gzip_never_merges(self, version):
        warnings = _warnings(_params(fmt="csv", merge=True, file_output="orders.csv.gz"), version)
        assert len(warnings) == 1 and ".gz" in warnings[0]


class TestDescriptions:
    def _props(self):
        tools, _ = _handler()
        return next(t for t in tools if t.name == "fastbcp_preview_export").inputSchema["properties"]

    def test_schema(self):
        props = self._props()
        source = props["source"]["properties"]
        assert "{secret:<store>:<path>}" in source["password"]["description"]
        assert "{secret:" in source["connect_string"]["description"]
        assert "tls_profile" in source["connect_string"]["description"]
        assert "ASOF(ts:" in source["query"]["description"]
        assert "xlsx" in props["output"]["properties"]["merge"]["description"]
        assert "unknown" in props["config_file"]["description"]

    @pytest.mark.asyncio
    async def test_workflow(self):
        _, handler = _handler()

        async def workflow(source_type):
            return _text(await handler("fastbcp_info", {
                "action": "workflow", "source_type": source_type, "output_format": "parquet"}))

        text = await workflow("backup_mssql")
        for needle in ("**Point in time** (1.8.1+)", "ASOF(lsn:", "FASTBCP_APPLY_SOURCEDB_LOGS=false",
                       "Passwords: secret references (FastBCP 1.8.1+)", "FASTBCP_SECRETS_KEEPASS_FILE"):
            assert needle in text, needle
        assert "FASTBCP_SOURCE_STRICT_SECURITY" in await workflow("adbc_pgsql")
        assert "FASTBCP_SOURCE_STRICT_SECURITY" not in await workflow("pgsql")
        assert "cannot be written in its connection string" in await workflow("oraodp")

    @pytest.mark.asyncio
    async def test_version_lists_the_new_flags(self):
        _, handler = _handler("1.8.1.0")
        text = _text(await handler("fastbcp_info", {"action": "version"}))
        assert "- Secret References: Yes" in text
        assert "- Backup Point in Time (backup_mssql): Yes" in text
        assert "- TLS Profiles (adbc_*): Yes" in text

    def test_instructions(self):
        assert "## FastBCP 1.8 notes" in SERVER_INSTRUCTIONS
        section = " ".join(
            SERVER_INSTRUCTIONS.split("## FastBCP 1.8 notes")[1].split("\n## ")[0].split())
        for needle in ("{secret:<store>:<path>}", "ASOF(lsn:<lsn>)", "FASTBCP_SECRETS_STORE",
                       "FASTBCP_SOURCE_STRICT_SECURITY", "FASTBCP_GEOPARQUET_VERSION",
                       "percent-encoded", "ArpeMSBackup 0.10.1", "ArpePGSQL 0.6.0"):
            assert needle in section, needle


class TestDocVersions:
    def test_18_at_latest_and_17_at_its_own_path(self):
        assert FASTBCP_DOC_VERSIONS[-1] == "1.8"
        aliases = DOC_URL_VERSION_ALIASES["fastbcp"]
        assert aliases == {"1.8": "latest"}
        assert DOC_URLS["fastbcp"].format(version=aliases.get("1.7", "1.7")).endswith("/1.7/sitemap")

    @pytest.mark.parametrize("detected,expected", [("1.8.1.0", "1.8"), ("1.7.5.0", "1.7"), (None, "1.8")])
    def test_best_version(self, detected, expected):
        assert best_version_for("fastbcp", detected, FASTBCP_DOC_VERSIONS) == expected
