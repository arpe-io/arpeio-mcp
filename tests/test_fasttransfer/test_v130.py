"""FastTransfer 1.3.0: adbc_informix, CHANGES(...) and WHERE on backup sources,
the keyring and bao secret stores, keepass #Field, docs 1.3 at /latest/."""

import pytest
from pydantic import ValidationError

from src.base.backup_changes import extract_changes
from src.base.secret_references import secret_store
from src.base.version_detector import ToolVersion
from src.fasttransfer.command_builder import CommandBuilder, get_supported_combinations
from src.fasttransfer.tools import create_tools
from src.fasttransfer.validators import ADBC_TYPES, TransferRequest, backup_log_backups_given
from src.fasttransfer.version import VERSION_REGISTRY, check_version_compatibility
from src.instructions import INSTRUCTIONS

BACKUPS = ["backup_mssql", "backup_rman"]


def _informix(**extra):
    conn = {
        "type": "adbc_informix",
        "server": "ifxhost:9089",
        "database": "stores",
        "schema": "informix",
        "table": "orders",
        "user": "informix",
        "password": "secret",
    }
    conn.update(extra)
    return conn


def _adbc(**extra):
    conn = {
        "type": "adbc_pgsql",
        "server": "pghost:5432",
        "database": "dwh",
        "schema": "stg",
        "table": "orders",
        "user": "loader",
        "password": "secret",
    }
    conn.update(extra)
    return conn


def _backup(source_type="backup_mssql", **extra):
    conn = {
        "type": source_type,
        "server": "D:\\BACKUP",
        "database": "erp_full.bak;erp_log_*.trn" if source_type == "backup_mssql" else "l0;arch/**",
    }
    conn.update(extra)
    return conn


def _request(source, target=None, **options):
    return TransferRequest(source=source, target=target or _adbc(), options=options)


def _errors(exc_info):
    return " | ".join(str(e["msg"]) for e in exc_info.value.errors())


def _value(command, flag):
    return command[command.index(flag) + 1]


def _command(request):
    return CommandBuilder("/nonexistent/FastTransfer").build_command(request)


def _warnings(params, version, detected=None):
    return check_version_compatibility(
        params, VERSION_REGISTRY[version], ToolVersion.parse(detected or version)
    )


def _handler(version="1.3.0.0"):
    builder = CommandBuilder("/nonexistent/FastTransfer")
    detector = builder.version_detector
    detector._detected_version = ToolVersion.parse(version)
    detector._detection_done = True
    return create_tools(
        builder, {"timeout": 60, "log_dir": None, "path": "/nonexistent/FastTransfer"}
    )


async def _call(name, arguments, version="1.3.0.0"):
    _, handler = _handler(version)
    result = await handler(name, arguments)
    content = result[0] if isinstance(result, tuple) else result
    return "\n".join(c.text for c in content)


class TestRegistry:
    def test_130_adds_informix_on_both_sides(self):
        new, old = VERSION_REGISTRY["1.3.0.0"], VERSION_REGISTRY["1.2.0.0"]
        assert new.source_types - old.source_types == {"adbc_informix"}
        assert new.target_types - old.target_types == {"adbc_informix"}
        assert new.parallelism_methods == old.parallelism_methods
        assert new.supports_backup_changes and new.supports_secret_vaults
        assert not (old.supports_backup_changes or old.supports_secret_vaults)

    def test_older_entries_have_no_informix(self):
        for version, caps in VERSION_REGISTRY.items():
            if version not in ("1.3.0.0", "1.4.0.0", "1.5.0.0"):
                assert "adbc_informix" not in caps.source_types | caps.target_types

    def test_capabilities_are_reported(self):
        builder = CommandBuilder("/nonexistent/FastTransfer")
        caps = builder._get_version_capabilities(VERSION_REGISTRY["1.3.0.0"])
        assert caps["supports_backup_changes"] is True
        assert caps["supports_secret_vaults"] is True
        assert "adbc_informix" in caps["source_types"]


class TestInformix:
    @pytest.mark.parametrize(
        "source,target", [(_informix(), _adbc()), (_adbc(), _informix()), (_informix(), _informix())]
    )
    def test_as_source_and_target(self, source, target):
        command = _command(_request(source, target))
        assert _value(command, "--sourceconnectiontype") == source["type"]
        assert _value(command, "--targetconnectiontype") == target["type"]

    def test_is_an_adbc_type(self):
        assert "adbc_informix" in ADBC_TYPES
        with pytest.raises(ValidationError, match="cannot be mixed"):
            _request(_informix(), _adbc(type="pgcopy"))

    @pytest.mark.parametrize("side", ["source", "target"])
    def test_no_trusted_authentication(self, side):
        conn = _informix(trusted_auth=True)
        del conn["user"], conn["password"]
        with pytest.raises(ValidationError, match="does not support trusted authentication"):
            _request(conn, _adbc()) if side == "source" else _request(_adbc(), conn)

    @pytest.mark.parametrize("method", ["Physical", "DBPartition", "Ctid"])
    def test_methods_refused(self, method):
        with pytest.raises(ValidationError):
            _request(_informix(), method=method)

    @pytest.mark.parametrize("method", ["Ntile", "RangeId", "Random", "DataDriven"])
    def test_key_methods_accepted(self, method):
        _request(_informix(), method=method, distribute_key_column="order_num")

    def test_backup_to_informix(self):
        _request(_backup(table="orders", schema="dbo"), _informix())

    def test_warning_before_130(self):
        warnings = _warnings({"source": _informix(), "target": _adbc()}, "1.2.0.0")
        assert len(warnings) == 1
        assert "adbc_informix" in warnings[0] and "1.3.0.0" in warnings[0]
        assert _warnings({"source": _informix(), "target": _adbc()}, "1.3.0.0") == []

    def test_combinations(self):
        adbc = [v for k, v in get_supported_combinations().items() if "adbc_" in k]
        assert len(adbc) == 2
        for targets in adbc:
            assert "IBM Informix (adbc_informix)" in targets


class TestChangesClause:
    @pytest.mark.parametrize(
        "source_type,clause,expected",
        [
            ("backup_mssql", "CHANGES()", "MODE:all"),
            ("backup_mssql", "changes(mode:NET)", "MODE:net"),
            (
                "backup_mssql",
                "CHANGES(FROMLSN:0000002E:00000191:0001, TOLSN:'123000000019100001', MODE:deletes_only)",
                "FROMLSN:0000002E:00000191:0001,TOLSN:123000000019100001,MODE:deletes_only",
            ),
            ("backup_rman", "CHANGES(FROMSCN:2326515)", "FROMSCN:2326515"),
            ("backup_rman", "CHANGES(TOSCN:9, FROMSCN:1)", "TOSCN:9,FROMSCN:1"),
        ],
    )
    def test_read(self, source_type, clause, expected):
        stripped, changes = extract_changes(f"SELECT * FROM LAB.ORDERS {clause}", source_type)
        assert changes == expected
        assert stripped.strip() == "SELECT * FROM LAB.ORDERS"

    @pytest.mark.parametrize(
        "source_type,query",
        [
            ("backup_mssql", "SELECT * FROM t -- CHANGES()"),
            ("backup_mssql", "SELECT * FROM t WHERE a = ' CHANGES()'"),
            ("backup_mssql", "SELECT * FROM changes"),
            ("backup_rman", 'SELECT * FROM "x CHANGES()"'),
        ],
    )
    def test_text_is_not_a_clause(self, source_type, query):
        assert extract_changes(query, source_type) == (query, None)

    @pytest.mark.parametrize(
        "source_type,query",
        [
            ("backup_mssql", "SELECT * FROM t CHANGES(FROMSCN:1)"),
            ("backup_rman", "SELECT * FROM t CHANGES(FROMLSN:1)"),
            ("backup_rman", "SELECT * FROM t CHANGES(FROMSCN:abc)"),
            ("backup_mssql", "SELECT * FROM t CHANGES(MODE:some)"),
            ("backup_mssql", "SELECT * FROM t CHANGES(MODE:net, MODE:all)"),
            ("backup_mssql", "SELECT * FROM t CHANGES() CHANGES()"),
            ("backup_mssql", "SELECT * FROM sys.tables CHANGES()"),
            ("backup_mssql", "SELECT * FROM arpemsbackup.log_events CHANGES()"),
            ("backup_rman", "SELECT * FROM ALL_TABLES CHANGES()"),
        ],
    )
    def test_refused(self, source_type, query):
        with pytest.raises(ValidationError, match="CHANGES"):
            _request(_backup(source_type, query=query))

    @pytest.mark.parametrize("source_type", BACKUPS)
    def test_passed_to_fasttransfer_as_written(self, source_type):
        query = "SELECT __action, id FROM LAB.ORDERS CHANGES(MODE:net) WHERE __action IN ('I', 'U')"
        command = _command(_request(_backup(source_type, query=query)))
        assert _value(command, "--query") == query

    def test_not_with_asof(self):
        query = "SELECT * FROM dbo.orders ASOF(ts:2026-12-07T10:15:00) CHANGES()"
        with pytest.raises(ValidationError, match="not both"):
            _request(_backup(query=query))

    @pytest.mark.parametrize(
        "source_type,driver", [("backup_mssql", "arpemsbackup"), ("backup_rman", "arpeorabackup")]
    )
    def test_not_with_the_driver_option(self, source_type, driver):
        source = _backup(
            source_type,
            query="SELECT * FROM LAB.ORDERS CHANGES()",
            connect_string=f"adbc.{driver}.path=/b;adbc.{driver}.changes=MODE:net",
        )
        del source["server"]
        with pytest.raises(ValidationError, match="once"):
            _request(source)


class TestBackupQuery:
    """The dialect of FastTransfer 1.3 (BackupSqlDialect)."""

    @pytest.mark.parametrize("source_type", BACKUPS)
    @pytest.mark.parametrize(
        "query",
        [
            "SELECT * FROM LAB.C_TYPES",
            'SELECT "ID", [N] FROM "LAB".[C_TYPES]',
            "SELECT SERIAL#, A$B, _X FROM LAB.T$1",
            "SELECT TOP 0 * FROM dbo.orders",
            "SELECT * FROM dbo.orders WHERE 1 = 0",
            "SELECT * FROM dbo.orders WHERE 1=0;",
            "SELECT * /* all */ FROM LAB.T -- the table",
            "SELECT * FROM LAB.T WHERE __commit_scn > 2326515 AND __action IN ('I', 'U')",
            "SELECT * FROM LAB.T WHERE __commit_scn BETWEEN 1 AND 9 AND __commit_scn <= 5",
            "SELECT * FROM arpemsbackup.log_events WHERE commit_time >= '2026-12-07' AND table_name = 'it''s'",
        ],
    )
    def test_accepted(self, source_type, query):
        _request(_backup(source_type, query=query))

    @pytest.mark.parametrize("source_type", BACKUPS)
    @pytest.mark.parametrize(
        "where",
        [
            "A = 1 OR B = 2",
            "A <> 1",
            "A + 1 > 2",
            "5 < A",
            "A > B",
            "A = NULL",
            "UPPER(S) = 'X'",
            "S LIKE 'X%'",
            "S IS NULL",
            "NOT A = 1",
            "(A = 1)",
            "A NOT IN (1, 2)",
            "A IN (SELECT X FROM LAB.U)",
            "A BETWEEN 1 AND B",
            "A = ?",
        ],
    )
    def test_filters_refused(self, source_type, where):
        with pytest.raises(ValidationError, match="'query' is limited to"):
            _request(_backup(source_type, query=f"SELECT * FROM LAB.T WHERE {where}"))

    def test_where_on_a_table_warns(self):
        params = {"source": _backup(query="SELECT * FROM dbo.orders WHERE id > 10")}
        warnings = _warnings(params, "1.3.0.0")
        assert len(warnings) == 1 and "not the columns of a table" in warnings[0]

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT * FROM dbo.orders WHERE 1 = 0",
            "SELECT * FROM arpemsbackup.log_events WHERE action = 'DELETE'",
            "SELECT * FROM dbo.orders CHANGES() WHERE __action = 'D'",
        ],
    )
    def test_where_the_driver_reads_does_not_warn(self, query):
        assert _warnings({"source": _backup(query=query)}, "1.3.0.0") == []


class TestBackupWarnings:
    @pytest.mark.parametrize("source_type", BACKUPS)
    def test_changes_before_130(self, source_type):
        params = {"source": _backup(source_type, query="SELECT * FROM LAB.T CHANGES()")}
        warnings = _warnings(params, "1.2.0.0")
        assert len(warnings) == 1 and "1.3.0.0" in warnings[0]
        assert _warnings(params, "1.3.0.0") == []

    def test_changes_need_the_log_backups(self):
        params = {"source": _backup(database="erp_full.bak", query="SELECT * FROM t CHANGES()")}
        warnings = _warnings(params, "1.3.0.0")
        assert len(warnings) == 1 and ".trn" in warnings[0]

    @pytest.mark.parametrize(
        "connect_string",
        [
            "uri=https://a.blob.core.windows.net/b/erp_log.trn?sv=1&sig=x",
            'adbc.arpemsbackup.path="D:\\bak\\erp_full.bak;D:\\bak\\erp_log.TRN"',
        ],
    )
    def test_log_backups_as_paths(self, connect_string):
        source = {"type": "backup_mssql", "database": "erp", "connect_string": connect_string}
        assert backup_log_backups_given(source)
        warnings = _warnings({"source": source}, "1.2.0.0", detected="1.2.3.0")
        assert any("1.2.4.0" in w for w in warnings)
        assert _warnings({"source": source}, "1.2.0.0", detected="1.2.4.0") == []


class TestSecrets:
    @pytest.mark.parametrize(
        "reference,store",
        [("{secret:bao:secret/dwh/loader#username}", "bao"), ("{secret:keyring:fastdiff/dwh}", "keyring")],
    )
    def test_new_stores(self, reference, store):
        assert secret_store(reference) == store

    @pytest.mark.parametrize(
        "reference",
        [
            "{secret:bao:secret/dwh/loader}",
            "{secret:keyring:fastdiff/dwh}",
            "{secret:keepass:Databases/DWH loader#UserName}",
        ],
    )
    def test_warning_before_130(self, reference):
        params = {"source": _adbc(password=reference)}
        warnings = _warnings(params, "1.2.0.0")
        assert len(warnings) == 1 and "1.3.0.0" in warnings[0]
        assert _warnings(params, "1.3.0.0") == []

    def test_user_takes_no_reference(self):
        params = {"source": _adbc(user="{secret:env:DWH_USER}")}
        warnings = _warnings(params, "1.3.0.0")
        assert len(warnings) == 1 and "--sourceuser" in warnings[0]

    @pytest.mark.asyncio
    async def test_keyring_is_windows_only(self):
        text = await _call("fasttransfer_preview_transfer", {
            "source": _adbc(password="{secret:keyring:fastdiff/dwh}"),
            "target": _adbc(table="copy"),
            "os_type": "linux",
        })
        assert "The keyring secret store" in text


class TestTools:
    def test_descriptions(self):
        tools, _ = _handler()
        props = {t.name: t for t in tools}["fasttransfer_preview_transfer"].inputSchema["properties"]
        for side in ("source", "target"):
            fields = props[side]["properties"]
            assert "adbc_informix" in fields["type"]["enum"]
            assert "adbc_informix" in fields["type"]["description"]
            for needle in ("keyring", "bao"):
                assert needle in fields["password"]["description"]
        assert "9089" in props["source"]["properties"]["server"]["description"]

    @pytest.mark.asyncio
    async def test_preview_of_changes(self):
        text = await _call("fasttransfer_preview_transfer", {
            "source": _backup(query="SELECT * FROM dbo.orders CHANGES(MODE:net)"),
            "target": _adbc(),
        })
        assert "CHANGES(MODE:net)" in text
        assert "are applied" not in text  # the log is read for its changes

    @pytest.mark.asyncio
    async def test_workflow_informix(self):
        text = await _call("fasttransfer_info", {
            "action": "workflow", "source_type": "adbc_informix", "target_type": "adbc_informix",
        })
        assert "DRDA listener" in text and "commit_interval_rows" in text

    @pytest.mark.asyncio
    @pytest.mark.parametrize("source_type,bound", [("backup_mssql", "FROMLSN"), ("backup_rman", "FROMSCN")])
    async def test_workflow_of_a_backup(self, source_type, bound):
        text = await _call("fasttransfer_info", {
            "action": "workflow", "source_type": source_type, "target_type": "adbc_informix",
        })
        assert f"CHANGES({bound}" in text
        assert "This pair is refused" not in text

    @pytest.mark.asyncio
    async def test_version(self):
        text = await _call("fasttransfer_info", {"action": "version"})
        assert "Backup Changes (CHANGES in the query): Yes" in text


def test_instructions():
    section = " ".join(INSTRUCTIONS.split("## FastTransfer 1.3 notes")[1].split("\n## ")[0].split())
    for needle in ("adbc_informix", "CHANGES(FROMLSN", "bao", "keyring", "ArpeMSBackup 1.0.0"):
        assert needle in section, needle
