"""FastTransfer 1.1.4 to 1.2.0: secret references in place of passwords (1.2),
backup_mssql log backups applied and point-in-time reads with ASOF (1.1.6),
TLS profiles (1.1.6), Create from a backup with the declared types (1.1.4),
docs 1.2 served at /latest/."""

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
    FASTTRANSFER_DOC_VERSIONS,
)
from src.fasttransfer.command_builder import CommandBuilder
from src.fasttransfer.tools import PREVIEW_OUTPUT_SCHEMA, create_tools
from src.fasttransfer.validators import (
    ConnectionConfig,
    TransferRequest,
    asof_point,
    backup_driver_option,
    extract_asof,
    is_secret_reference,
    names_log_backups,
    secret_references,
    secret_store,
)
from src.fasttransfer.version import VERSION_REGISTRY, check_version_compatibility
from src.instructions import INSTRUCTIONS as SERVER_INSTRUCTIONS

PG_TARGET = {
    "type": "pgcopy",
    "server": "pghost:5432",
    "database": "dwh",
    "schema": "stg",
    "table": "orders",
    "user": "loader",
    "password": "{secret:wincred:DWH_PROD_loader}",
}


def _mssql_source(**extra):
    src = {
        "type": "mssql",
        "server": "sqlprod01",
        "database": "ERP",
        "schema": "dbo",
        "table": "orders",
        "trusted_auth": True,
    }
    src.update(extra)
    return src


def _backup(**extra):
    src = {
        "type": "backup_mssql",
        "server": "D:\\MSSQLBACKUP",
        "database": "erp_full.bak;erp_log_*.trn",
    }
    if "query" not in extra and "table" not in extra:
        src["query"] = "SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)"
    src.update(extra)
    return src


ADBC_TARGET = {
    "type": "adbc_mssql",
    "server": "sqlrecovery",
    "database": "recovery",
    "schema": "dbo",
    "table": "orders_1015",
    "trusted_auth": True,
}


def _builder(version=None):
    builder = CommandBuilder("/nonexistent/FastTransfer")
    if version:
        detector = builder.version_detector
        detector._detected_version = ToolVersion.parse(version)
        detector._detection_done = True
        assert detector.capabilities is VERSION_REGISTRY[version]
    return builder


def _handler(version=None, builder=None):
    return create_tools(
        builder or _builder(version),
        {"timeout": 60, "log_dir": None, "path": "/nonexistent/FastTransfer"},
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


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #


class TestRegistry:
    def test_latest_is_150(self):
        latest = max(VERSION_REGISTRY, key=lambda v: tuple(int(x) for x in v.split(".")))
        assert latest == "1.5.0.0"

    @pytest.mark.parametrize(
        "version,declared,point,tls,secrets",
        [
            ("1.1.0.0", False, False, False, False),
            ("1.1.4.0", True, False, False, False),
            ("1.1.6.0", True, True, True, False),
            ("1.2.0.0", True, True, True, True),
        ],
    )
    def test_flags(self, version, declared, point, tls, secrets):
        caps = VERSION_REGISTRY[version]
        assert caps.supports_backup_declared_types is declared
        assert caps.supports_backup_point_in_time is point
        assert caps.supports_tls_profiles is tls
        assert caps.supports_secret_references is secrets
        assert caps.supports_create_load_mode and caps.requires_license

    @pytest.mark.parametrize(
        "detected,expected",
        [("1.1.3.0", "1.1.0.0"), ("1.1.5.0", "1.1.4.0"), ("1.1.6.0", "1.1.6.0"), ("1.2.1.0", "1.2.0.0")],
    )
    def test_unlisted_patch_releases_take_the_previous_entry(self, detected, expected):
        builder = CommandBuilder("/nonexistent/FastTransfer")
        detector = builder.version_detector
        detector._detected_version = ToolVersion.parse(detected)
        detector._detection_done = True
        assert detector.capabilities is VERSION_REGISTRY[expected]

    def test_capabilities_report_the_new_flags(self):
        caps = _builder("1.2.0.0").get_version()["capabilities"]
        assert caps["supports_secret_references"] is True
        assert caps["supports_backup_point_in_time"] is True
        assert caps["supports_tls_profiles"] is True
        assert caps["supports_backup_declared_types"] is True
        old = _builder("1.1.0.0").get_version()["capabilities"]
        assert old["supports_secret_references"] is False


# --------------------------------------------------------------------------- #
# Secret references
# --------------------------------------------------------------------------- #


class TestSecretHelpers:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("{secret:wincred:DWH_PROD_loader}", True),
            ("{secret:DWH_PROD_loader}", True),
            ("{secret:keepass:Databases/Production/ERP reader}", True),
            ("S3cr3t!", False),
            ("x{secret:env:PWD}", False),
            (None, False),
        ],
    )
    def test_is_secret_reference(self, value, expected):
        assert is_secret_reference(value) is expected

    def test_references_in_a_connect_string(self):
        cs = (
            "Server=sqldwh01;Database=DWH;User ID={secret:wincred:DWH_user};"
            "Password={secret:wincred:DWH_PROD_loader};Encrypt=True"
        )
        assert secret_references(cs) == [
            "{secret:wincred:DWH_user}",
            "{secret:wincred:DWH_PROD_loader}",
        ]
        assert secret_references("uri=postgresql://erp_reader:{secret:file:erp_reader}@pgprod:5432/erp") == [
            "{secret:file:erp_reader}"
        ]

    @pytest.mark.parametrize(
        "reference,store",
        [
            ("{secret:wincred:DWH}", "wincred"),
            ("{secret:keepass:uuid:4F1C2E7A}", "keepass"),
            ("{secret:file:dwh_loader}", "file"),
            ("{secret:env:DWH_PWD}", "env"),
            ("{secret:DWH_PROD_loader}", None),
        ],
    )
    def test_secret_store(self, reference, store):
        assert secret_store(reference) == store


class TestSecretValidation:
    @pytest.mark.parametrize("side", ["source", "target"])
    def test_reference_in_password_with_connect_string_is_refused(self, side):
        """FastTransfer 1.2: a reference in a password option is refused when the
        connection string of the same side is given."""
        conn = {
            "type": "msbulk",
            "database": "DWH",
            "connect_string": "Server=sqldwh01;Database=DWH;User ID=loader",
            "password": "{secret:wincred:DWH_PROD_loader}",
        }
        with pytest.raises(ValidationError) as exc:
            ConnectionConfig(**conn)
        message = _errors(exc)
        assert "is not used with connect_string" in message
        assert "Put the reference in the connect_string" in message

    def test_plain_password_with_connect_string_keeps_its_message(self):
        with pytest.raises(ValidationError) as exc:
            ConnectionConfig(type="msbulk", database="DWH", connect_string="Server=x", password="p")
        assert "connect_string cannot be used with: password" in _errors(exc)

    def test_reference_in_password_and_connect_string_accepted(self):
        request = TransferRequest(
            source=_mssql_source(),
            target=dict(PG_TARGET),
        )
        command = _builder().build_command(request)
        assert _value(command, "--targetpassword") == "{secret:wincred:DWH_PROD_loader}"

        request = TransferRequest(
            source=_mssql_source(),
            target={
                "type": "msbulk",
                "database": "DWH",
                "schema": "dbo",
                "table": "orders",
                "connect_string": "Server=sqldwh01;Database=DWH;User ID=loader;"
                "Password={secret:keepass:uuid:4F1C2E7A9B3D4E5F8A6B7C8D9E0F1A2B}",
            },
        )
        assert "{secret:keepass:uuid:" in _value(_builder().build_command(request), "--targetconnectstring")


class TestSecretMaskingAndRoundTrip:
    def test_reference_shown_plain_password_masked(self):
        builder = _builder()
        request = TransferRequest(
            source=_mssql_source(trusted_auth=False, user="erp_reader", password="S3cr3t!"),
            target=dict(PG_TARGET),
        )
        command = builder.build_command(request)
        display = builder.format_command_display(command, mask=True)
        assert "S3cr3t!" not in display
        assert "{secret:wincred:DWH_PROD_loader}" in display
        masked = builder.mask_password(command)
        assert masked[command.index("--sourcepassword") + 1] == "******"

    def test_connect_string_stays_masked(self):
        builder = _builder()
        cmd = ["FastTransfer", "--targetconnectstring", "Server=x;Password={secret:env:PWD};User ID=u"]
        assert builder.mask_password(cmd)[2] == "******"

    @pytest.mark.parametrize(
        "reference",
        [
            "{secret:wincred:DWH_PROD_loader}",
            "{secret:keepass:Databases/Production/DWH loader}",
            "{secret:DWH_PROD_loader}",
        ],
    )
    def test_command_string_round_trip(self, reference):
        """The quoted command_string gives the execute tool the same argv (#4)."""
        target = dict(PG_TARGET, password=reference)
        command = _builder().build_command(TransferRequest(source=_mssql_source(), target=target))
        assert parse_command(join_command(command)) == command
        assert f"'{reference}'" in join_command(command)

    @pytest.mark.asyncio
    async def test_execute_passes_the_reference_unchanged(self):
        builder = _builder()
        _, handler = _handler(builder=builder)
        _content, preview = await handler("fasttransfer_preview_transfer", {
            "source": _mssql_source(),
            "target": dict(PG_TARGET, password="{secret:keepass:Databases/Production/DWH loader}"),
            "options": {"method": "None"},
        })
        assert preview["status"] == "ok", preview
        builder._preview_only = False
        run = Mock(return_value=Mock(returncode=0, stdout="ok", stderr=""))
        with patch("src.base.command_builder.subprocess.run", run):
            _content, result = await handler("fasttransfer_execute_transfer", {
                "command": preview["command_string"], "confirmation": True,
            })
        assert result["success"] is True
        argv = run.call_args[0][0]
        assert _value(argv, "--targetpassword") == "{secret:keepass:Databases/Production/DWH loader}"
        assert argv == preview["command"]


class TestSecretWarnings:
    @pytest.mark.parametrize("version", ["1.1.6.0", "1.1.0.0", "1.0.0.0"])
    def test_reference_before_12_warns(self, version):
        params = {"source": _mssql_source(), "target": dict(PG_TARGET)}
        warnings = _warnings(params, version)
        assert any("1.2.0.0" in w and "literally" in w and "target password" in w for w in warnings)

    def test_reference_in_connect_string_before_12_warns(self):
        params = {
            "source": {"type": "adbc_pgsql", "database": "erp",
                       "connect_string": "uri=postgresql://erp_reader:{secret:file:erp_reader}@pgprod:5432/erp"},
            "target": {"type": "adbc_mssql", "database": "x"},
        }
        warnings = _warnings(params, "1.1.6.0")
        assert any("source connect_string" in w and "1.2.0.0" in w for w in warnings)

    def test_no_warning_on_12(self):
        params = {"source": _mssql_source(), "target": dict(PG_TARGET)}
        assert _warnings(params, "1.2.0.0") == []

    def test_oracle_native_quote_limit(self):
        params = {
            "source": _mssql_source(),
            "target": dict(PG_TARGET, type="orabulk"),
        }
        warnings = _warnings(params, "1.2.0.0")
        assert any("orabulk" in w and "single and a double quote" in w for w in warnings)

    @pytest.mark.asyncio
    async def test_preview_notes_and_wincred_on_linux(self):
        _, handler = _handler("1.2.0.0")
        content, structured = await handler("fasttransfer_preview_transfer", {
            "source": _mssql_source(),
            "target": dict(PG_TARGET),
            "options": {"method": "None"},
            "os_type": "linux",
        })
        assert structured["status"] == "ok", structured
        text = _text(content)
        assert "**Secret references**" in text and "single quotes" in text
        assert any("wincred" in w and "Windows only" in w for w in structured["warnings"])
        assert "{secret:wincred:DWH_PROD_loader}" in structured["command_display"]
        jsonschema.validate(structured, PREVIEW_OUTPUT_SCHEMA)

    @pytest.mark.asyncio
    async def test_no_wincred_warning_on_windows_or_default(self):
        _, handler = _handler("1.2.0.0")
        for extra in ({"os_type": "windows"}, {}):
            _content, structured = await handler("fasttransfer_preview_transfer", {
                "source": _mssql_source(),
                "target": dict(PG_TARGET),
                "options": {"method": "None"},
                **extra,
            })
            assert structured["status"] == "ok"
            assert structured["warnings"] == []


# --------------------------------------------------------------------------- #
# backup_mssql: log backups and point in time
# --------------------------------------------------------------------------- #


class TestAsofParsing:
    @pytest.mark.parametrize(
        "sql,stripped,point",
        [
            ("SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)", "SELECT * FROM dbo.orders", "ts:2026-12-07T10:15:00"),
            ("SELECT * FROM dbo.orders asof ( lsn:0000002E:00000191:0001 )", "SELECT * FROM dbo.orders", "lsn:0000002E:00000191:0001"),
            ("SELECT * FROM [dbo].[orders] ASOF('ts:2026-12-07T10:15:00.123')", "SELECT * FROM [dbo].[orders]", "ts:2026-12-07T10:15:00.123"),
            ("SELECT * FROM dbo.orders ASOF(TS:'2026-12-07T10:15:00')", "SELECT * FROM dbo.orders", "ts:2026-12-07T10:15:00"),
            ("SELECT * FROM dbo.orders", "SELECT * FROM dbo.orders", None),
            # Not live SQL: a comment, a quoted name
            ("SELECT * FROM dbo.orders -- ASOF(ts:2026-12-07T10:15:00)", None, None),
            ('SELECT * FROM "x ASOF(ts:1)"', None, None),
            # DuckDB's ASOF JOIN is not the clause
            ("SELECT * FROM t1 ASOF JOIN t2 ON t1.ts >= t2.ts", None, None),
        ],
    )
    def test_extract(self, sql, stripped, point):
        got_sql, got_point = extract_asof(sql)
        assert got_point == point
        if stripped is None:
            assert got_sql == sql
        else:
            # as in FastTransfer, the whitespace before the clause stays in the query
            assert got_sql.rstrip() == stripped

    def test_malformed_and_repeated_clauses(self):
        with pytest.raises(ValueError, match="ASOF takes lsn:<lsn> or ts:"):
            extract_asof("SELECT * FROM dbo.orders ASOF(2026-12-07)")
        with pytest.raises(ValueError, match="more than once"):
            extract_asof("SELECT * FROM a ASOF(ts:1) UNION SELECT * FROM b ASOF(ts:2)")
        assert asof_point("SELECT * FROM dbo.orders ASOF(2026-12-07)") is None

    def test_log_backups_and_driver_options(self):
        assert names_log_backups("erp_full.bak;erp_log_*.trn")
        assert names_log_backups("FULL.BAK;LOG.TRN")
        assert not names_log_backups("erp_full.bak;erp_diff_*.bak")
        cs = 'adbc.arpemsbackup.path=/backup;adbc.arpemsbackup.file="full.bak;log_1.trn";adbc.arpemsbackup.restore_point=ts:2026-12-07T10:15:00'
        assert backup_driver_option(cs, "file") == "full.bak;log_1.trn"
        assert backup_driver_option(cs, "restore_point") == "ts:2026-12-07T10:15:00"
        assert backup_driver_option(cs, "restore_log") is None


class TestPointInTimeValidation:
    def test_asof_query_accepted_and_kept(self):
        """The clause is FastTransfer's to take out: the query is passed as written."""
        request = TransferRequest(
            source=_backup(),
            target=dict(ADBC_TARGET),
            options={"method": "Physical", "degree": 4, "load_mode": "Create"},
        )
        command = _builder().build_command(request)
        assert _value(command, "--query") == "SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)"
        assert _value(command, "--sourcedatabase") == "erp_full.bak;erp_log_*.trn"

    def test_asof_with_top_and_columns(self):
        TransferRequest(
            source=_backup(query="SELECT TOP 100 id, amount FROM dbo.orders ASOF(lsn:0000002E:00000191:0001)"),
            target=dict(ADBC_TARGET),
        )

    def test_other_sql_is_still_refused(self):
        with pytest.raises(ValidationError) as exc:
            TransferRequest(
                source=_backup(query="SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00) ORDER BY id"),
                target=dict(ADBC_TARGET),
            )
        assert "ASOF(ts:" in _errors(exc)  # the form names the clause

    def test_malformed_asof_is_refused(self):
        with pytest.raises(ValidationError) as exc:
            TransferRequest(
                source=_backup(query="SELECT * FROM dbo.orders ASOF(2026-12-07)"),
                target=dict(ADBC_TARGET),
            )
        assert "ASOF takes lsn:<lsn> or ts:" in _errors(exc)

    def test_asof_with_restore_point_in_connect_string_is_refused(self):
        """FastTransfer: the clause and a restore_point of the connection string: refused."""
        source = {
            "type": "backup_mssql",
            "database": "",
            "connect_string": (
                'adbc.arpemsbackup.path=D:\\MSSQLBACKUP;adbc.arpemsbackup.file="erp_full.bak;erp_log_*.trn";'
                "adbc.arpemsbackup.restore_point=lsn:0000002E:00000191:0001"
            ),
            "query": "SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)",
        }
        with pytest.raises(ValidationError) as exc:
            TransferRequest(source=source, target=dict(ADBC_TARGET))
        message = _errors(exc)
        assert "adbc.arpemsbackup.restore_point=lsn:0000002E:00000191:0001" in message
        assert "give the point once" in message

    def test_asof_with_backup_rman_is_refused(self):
        with pytest.raises(ValidationError) as exc:
            TransferRequest(
                source={"type": "backup_rman", "server": "/backup/rman", "database": "l0;l1/**",
                        "query": "SELECT * FROM TPCH.ORDERS ASOF(ts:2026-12-07T10:15:00)"},
                target=dict(ADBC_TARGET),
            )
        assert "backup_mssql only, not backup_rman" in _errors(exc)

    def test_asof_on_a_database_source_is_refused(self):
        with pytest.raises(ValidationError) as exc:
            TransferRequest(
                source=_mssql_source(table=None, schema=None, query="SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00)"),
                target=dict(PG_TARGET),
            )
        assert "backup_mssql only, not mssql" in _errors(exc)

    def test_duckdb_asof_join_is_not_refused(self):
        TransferRequest(
            source={"type": "duckdb", "server": "x", "database": "db.duckdb", "trusted_auth": True,
                    "query": "SELECT * FROM t1 ASOF JOIN t2 ON t1.ts >= t2.ts"},
            target=dict(PG_TARGET, type="pgsql"),
        )


class TestPointInTimeWarnings:
    def _params(self, **source):
        return {
            "source": _backup(**source),
            "target": dict(ADBC_TARGET),
            "options": {"method": "Physical"},
        }

    @pytest.mark.parametrize("version", ["1.1.0.0", "1.1.4.0"])
    def test_asof_and_trn_before_116(self, version):
        warnings = _warnings(self._params(), version)
        assert any("ASOF(ts:2026-12-07T10:15:00)" in w and "1.1.6.0" in w for w in warnings)
        assert any(".trn" in w and "ignores them" in w for w in warnings)

    def test_trn_alone_before_116(self):
        warnings = _warnings(self._params(query=None, schema="dbo", table="orders"), "1.1.4.0")
        assert len(warnings) == 1 and "full and differential" in warnings[0]

    def test_trn_in_connect_string_file_before_116(self):
        params = self._params(
            server=None,
            database="",
            connect_string='adbc.arpemsbackup.path=/b;adbc.arpemsbackup.file="f.bak;l.trn"',
        )
        assert any(".trn" in w for w in _warnings(params, "1.1.0.0"))

    def test_restore_point_lsn_in_connect_string_before_116(self):
        params = self._params(
            query=None, schema="dbo", table="orders", server=None, database="",
            connect_string="adbc.arpemsbackup.path=/b;adbc.arpemsbackup.file=f.bak;"
            "adbc.arpemsbackup.restore_point=ts:2026-12-07T10:15:00",
        )
        assert any("restore_point=ts:2026-12-07T10:15:00" in w for w in _warnings(params, "1.1.0.0"))

    @pytest.mark.parametrize("version", ["1.1.6.0", "1.2.0.0"])
    def test_no_warning_from_116(self, version):
        assert _warnings(self._params(), version) == []

    def test_asof_without_log_backups_warns(self):
        warnings = _warnings(self._params(database="erp_full.bak"), "1.2.0.0")
        assert len(warnings) == 1 and "give the log backups (.trn)" in warnings[0]

    def test_create_from_backup_before_114(self):
        params = self._params(query=None, schema="dbo", table="orders", database="erp_full.bak")
        params["options"]["load_mode"] = "Create"
        assert any("generic column types" in w and "1.1.4.0" in w for w in _warnings(params, "1.1.0.0"))
        assert _warnings(params, "1.1.4.0") == []


class TestPointInTimePreview:
    @pytest.mark.asyncio
    async def test_explanation_names_the_point(self):
        _, handler = _handler("1.2.0.0")
        _content, structured = await handler("fasttransfer_preview_transfer", {
            "source": _backup(),
            "target": dict(ADBC_TARGET),
            "options": {"method": "Physical", "degree": 4, "load_mode": "Create"},
            "os_type": "windows",
        })
        assert structured["status"] == "ok", structured
        assert structured["warnings"] == []
        assert "as it was at ts:2026-12-07T10:15:00" in structured["explanation"]
        assert parse_command(structured["command_string"]) == structured["command"]
        jsonschema.validate(structured, PREVIEW_OUTPUT_SCHEMA)

    @pytest.mark.asyncio
    async def test_explanation_says_log_backups_are_applied(self):
        _, handler = _handler("1.2.0.0")
        _content, structured = await handler("fasttransfer_preview_transfer", {
            "source": _backup(query=None, schema="dbo", table="orders"),
            "target": dict(ADBC_TARGET),
        })
        assert structured["status"] == "ok", structured
        assert "log backups (.trn) among the files are applied" in structured["explanation"]


# --------------------------------------------------------------------------- #
# Tool descriptions, workflow, instructions, docs
# --------------------------------------------------------------------------- #


class TestDescriptions:
    def _preview_schema(self):
        tools, _ = _handler()
        return next(t for t in tools if t.name == "fasttransfer_preview_transfer").inputSchema

    def test_password_fields_describe_secret_references(self):
        props = self._preview_schema()["properties"]
        for side in ("source", "target"):
            text = props[side]["properties"]["password"]["description"]
            for needle in ("{secret:<store>:<path>}", "wincred", "keepass", "file", "env", "connect_string"):
                assert needle in text, (side, needle)
            assert "{secret:" in props[side]["properties"]["connect_string"]["description"]
            assert "tls_profile" in props[side]["properties"]["connect_string"]["description"]

    def test_query_and_database_describe_point_in_time(self):
        source = self._preview_schema()["properties"]["source"]["properties"]
        assert "ASOF(ts:" in source["query"]["description"]
        assert "ASOF(lsn:" in source["query"]["description"]
        assert ".trn" in source["database"]["description"]


class TestWorkflow:
    @pytest.mark.asyncio
    async def test_secrets_section_on_every_pair(self):
        _, handler = _handler()
        text = _text(await handler("fasttransfer_info", {
            "action": "workflow", "source_type": "mssql", "target_type": "orabulk",
        }))
        assert "### Passwords: secret references (FastTransfer 1.2+)" in text
        for env in (
            "FASTTRANSFER_SECRETS_STORE",
            "FASTTRANSFER_SECRETS_KEEPASS_FILE",
            "FASTTRANSFER_SECRETS_KEEPASS_KEY",
            "FASTTRANSFER_SECRETS_KEEPASS_PASSWORD",
            "FASTTRANSFER_SECRETS_FILE_DIR",
        ):
            assert env in text
        assert "cannot be written in its connection string" in text  # Oracle native target

    @pytest.mark.asyncio
    async def test_backup_mssql_point_in_time(self):
        _, handler = _handler()
        text = _text(await handler("fasttransfer_info", {
            "action": "workflow", "source_type": "backup_mssql", "target_type": "adbc_pgsql",
        }))
        for needle in ("**Log backups** (1.1.6+)", "**Point in time** (1.1.6+)", "ASOF(lsn:", "FULL recovery model",
                       "restore_log=false", "`lsn:` / `ts:`"):
            assert needle in text, needle

    @pytest.mark.asyncio
    async def test_backup_rman_has_no_point_in_time(self):
        _, handler = _handler()
        text = _text(await handler("fasttransfer_info", {
            "action": "workflow", "source_type": "backup_rman", "target_type": "adbc_pgsql",
        }))
        assert "for `backup_mssql` only" in text
        assert "**Point in time**" not in text

    @pytest.mark.asyncio
    async def test_adbc_tls_profiles(self):
        _, handler = _handler()
        text = _text(await handler("fasttransfer_info", {
            "action": "workflow", "source_type": "adbc_mssql", "target_type": "adbc_pgsql",
        }))
        for needle in ("FASTTRANSFER_SOURCE_STRICT_SECURITY", "FASTTRANSFER_TARGET_STRICT_SECURITY",
                       "`pqc`", "`cnsa2`", "`cnsa1`", "ARPEIO_ADBC_TLS_PROFILE"):
            assert needle in text, needle

    @pytest.mark.asyncio
    async def test_version_lists_the_new_flags(self):
        _, handler = _handler("1.2.0.0")
        text = _text(await handler("fasttransfer_info", {"action": "version"}))
        assert "- Secret References: Yes" in text
        assert "- Backup Point in Time / Log Backups (backup_mssql): Yes" in text


class TestInstructions:
    def _section(self):
        assert "## FastTransfer 1.2 notes" in SERVER_INSTRUCTIONS
        return " ".join(SERVER_INSTRUCTIONS.split("## FastTransfer 1.2 notes")[1].split("\n## ")[0].split())

    def test_fasttransfer_12_notes(self):
        section = self._section()
        for needle in (
            "{secret:<store>:<path>}",
            "FASTTRANSFER_SECRETS_STORE",
            "FASTTRANSFER_SECRETS_FILE_DIR",
            "ASOF(ts:YYYY-MM-DDTHH:MM:SS[.fff])",
            "ASOF(lsn:<lsn>)",
            "adbc.arpemsbackup.restore_log=false",
            "FASTTRANSFER_SOURCE_STRICT_SECURITY",
            "(`backup_mssql`, 1.1.6+)",
            "(`adbc_*`, 1.1.6+)",
            "(1.1.4+",
        ):
            assert needle in section, needle

    def test_bundled_driver_versions_of_120(self):
        section = self._section()
        for driver in (
            "ArpeMSSQL 0.8.10",
            "ArpePGSQL 0.5.11",
            "ArpeOracle 0.5.3",
            "ArpeNetezza 0.3.16",
            "ArpeDb2 0.4.8",
            "ArpeTeradata 0.4.3",
            "ArpeMSBackup 0.10.0",
            "ArpeOraBackup 0.4.1",
        ):
            assert driver in section, driver


class TestDocVersions:
    def test_13_is_the_latest_doc_version(self):
        assert FASTTRANSFER_DOC_VERSIONS[-1] == "1.5"

    def test_13_served_at_latest_and_12_at_its_own_path(self):
        aliases = DOC_URL_VERSION_ALIASES["fasttransfer"]
        assert aliases == {"1.5": "latest"}
        assert DOC_URLS["fasttransfer"].format(version=aliases.get("1.5", "1.5")) == (
            "https://fasttransfer-docs.arpe.io/latest/sitemap"
        )
        assert DOC_URLS["fasttransfer"].format(version=aliases.get("1.2", "1.2")) == (
            "https://fasttransfer-docs.arpe.io/1.2/sitemap"
        )
        assert DOC_URLS["fasttransfer"].format(version=aliases.get("1.1", "1.1")) == (
            "https://fasttransfer-docs.arpe.io/1.1/sitemap"
        )

    @pytest.mark.parametrize(
        "detected,expected",
        [("1.3.0.0", "1.3"), ("1.2.0.0", "1.2"), ("1.1.6.0", "1.1"), ("1.1.0.0", "1.1"), ("1.4.0.0", "1.4"), ("1.5.0.0", "1.5"), (None, "1.5")],
    )
    def test_detected_version_maps_to_doc_version(self, detected, expected):
        assert best_version_for("fasttransfer", detected, FASTTRANSFER_DOC_VERSIONS) == expected
