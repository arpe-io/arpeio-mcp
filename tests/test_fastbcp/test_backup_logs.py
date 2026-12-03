"""SQL Server log backups with backup_mssql (FastBCP 1.7.3 to 1.7.5).

1.7.3: the changes of a table (adbc.arpemsbackup.read_mode).
1.7.4: the table at the end of the log (adbc.arpemsbackup.restore_log=true).
1.7.5: log backups (.trn) in --database are applied, FASTBCP_APPLY_SOURCEDB_LOGS,
       paths and ** in --database.
"""

import jsonschema
import pytest
from pydantic import ValidationError

from src.base.version_detector import ToolVersion
from src.fastbcp.command_builder import CommandBuilder
from src.fastbcp.tools import PREVIEW_OUTPUT_SCHEMA, create_tools
from src.fastbcp.validators import (
    ExportRequest,
    backup_driver_option,
    has_backup_paths,
    names_log_backups,
)
from src.fastbcp.version import VERSION_REGISTRY, check_version_compatibility

CHANGES_CONNECT_STRING = (
    'adbc.arpemsbackup.path=/var/opt/mssql/backup;'
    'adbc.arpemsbackup.file="sales_full.bak;sales_log_1.trn;sales_log_2.trn";'
    'adbc.arpemsbackup.read_mode=changes'
)


def _ver(version: str) -> ToolVersion:
    return ToolVersion.parse(version)


def _handler():
    builder = CommandBuilder("/nonexistent/FastBCP")  # preview-only mode
    _tools, handler = create_tools(builder, {"timeout": 60, "log_dir": None, "path": "/nonexistent/FastBCP"})
    return handler


class TestHelpers:
    @pytest.mark.parametrize(
        "connect_string,name,expected",
        [
            (CHANGES_CONNECT_STRING, "read_mode", "changes"),
            (CHANGES_CONNECT_STRING, "file", "sales_full.bak;sales_log_1.trn;sales_log_2.trn"),
            (CHANGES_CONNECT_STRING, "path", "/var/opt/mssql/backup"),
            ("adbc.arpemsbackup.restore_log=TRUE", "restore_log", "true"),
            ("ADBC.ArpeMSBackup.Restore_Log = false ;x=1", "restore_log", "false"),
            ("adbc.arpemsbackup.geospatial=wkb", "restore_log", None),
            (None, "read_mode", None),
        ],
    )
    def test_backup_driver_option(self, connect_string, name, expected):
        assert backup_driver_option(connect_string, name) == expected

    @pytest.mark.parametrize(
        "database,expected",
        [
            ("sales_full.bak;sales_log_*.trn", True),
            ("full.bak; LOG_1.TRN", True),
            ("sales_*.bak", False),
            ("*", False),
            (None, False),
        ],
    )
    def test_names_log_backups(self, database, expected):
        assert names_log_backups(database) is expected

    @pytest.mark.parametrize(
        "database,expected",
        [("full/*.bak;logs/**", True), ("**", True), ("D:\\bak\\*.bak", True), ("sales_*.bak", False)],
    )
    def test_has_backup_paths(self, database, expected):
        assert has_backup_paths(database) is expected


class TestRegistry:
    @pytest.mark.parametrize(
        "version,changes,restore_log,log_backups",
        [
            ("1.7.0.0", False, False, False),
            ("1.7.3.0", True, False, False),
            ("1.7.4.0", True, True, False),
            ("1.7.5.0", True, True, True),
        ],
    )
    def test_flags(self, version, changes, restore_log, log_backups):
        caps = VERSION_REGISTRY[version]
        assert caps.supports_backup_mssql_changes is changes
        assert caps.supports_backup_mssql_restore_log is restore_log
        assert caps.supports_backup_mssql_log_backups is log_backups
        assert caps.supports_backup_encryption and caps.supports_backup_rman_paths

    def test_1_7_x_keep_the_1_7_0_types(self):
        for version in ("1.7.3.0", "1.7.4.0", "1.7.5.0"):
            assert VERSION_REGISTRY[version].source_types == VERSION_REGISTRY["1.7.0.0"].source_types


class TestVersionWarnings:
    def _warn(self, source, registry_version, detected):
        return check_version_compatibility(
            {"source": {"type": "backup_mssql", **source}, "options": {"method": "Physical"}},
            VERSION_REGISTRY[registry_version],
            _ver(detected),
        )

    def test_log_backups_before_1_7_5_warn(self):
        warnings = self._warn({"database": "sales_full.bak;sales_log_*.trn"}, "1.7.4.0", "1.7.4.0")
        assert len(warnings) == 1 and "1.7.5.0+" in warnings[0] and ".trn" in warnings[0]
        assert self._warn({"database": "sales_full.bak;sales_log_*.trn"}, "1.7.5.0", "1.7.5.0") == []

    def test_paths_before_1_7_5_warn(self):
        warnings = self._warn({"database": "full/*;logs/**"}, "1.7.0.0", "1.7.2.0")
        assert len(warnings) == 1 and "paths" in warnings[0] and "1.7.5.0+" in warnings[0]

    def test_read_mode_before_1_7_3_warns(self):
        warnings = self._warn({"database": "", "connect_string": CHANGES_CONNECT_STRING}, "1.7.0.0", "1.7.2.0")
        assert len(warnings) == 1 and "1.7.3.0+" in warnings[0]
        assert self._warn({"database": "", "connect_string": CHANGES_CONNECT_STRING}, "1.7.3.0", "1.7.3.0") == []

    def test_restore_log_before_1_7_4_warns(self):
        source = {"database": "sales_full.bak", "connect_string": "adbc.arpemsbackup.restore_log=true"}
        warnings = self._warn(source, "1.7.3.0", "1.7.3.0")
        assert len(warnings) == 1 and "1.7.4.0+" in warnings[0]
        assert self._warn(source, "1.7.4.0", "1.7.4.0") == []

    def test_encrypted_log_backups_on_1_6_warn_twice(self):
        source = {"database": "full.bak;log_*.trn", "user": "/keys/cert.pvk"}
        assert len(self._warn(source, "1.6.0.0", "1.6.5.0")) == 2

    def test_plain_bak_on_1_7_0_no_warning(self):
        assert self._warn({"database": "sales_*.bak"}, "1.7.0.0", "1.7.0.0") == []

    def test_backup_mssql_on_1_4_only_the_type_warning(self):
        warnings = self._warn({"database": "full.bak;log.trn"}, "1.4.0.0", "1.4.2.0")
        assert len(warnings) == 1 and "1.5.0.0+" in warnings[0]


class TestValidation:
    def _request(self, source, method="None"):
        return ExportRequest(
            source={"type": "backup_mssql", "schema": "dbo", "table": "orders", **source},
            output={"format": "parquet", "directory": "/export/orders"},
            options={"method": method},
        )

    def test_changes_need_no_server_nor_database(self):
        request = self._request({"database": "", "connect_string": CHANGES_CONNECT_STRING})
        assert request.source.server is None

    def test_changes_refuse_physical(self):
        with pytest.raises(ValidationError, match="parallel method None only"):
            self._request({"database": "", "connect_string": CHANGES_CONNECT_STRING}, method="Physical")

    def test_changes_refuse_restore_log(self):
        connect_string = CHANGES_CONNECT_STRING + ";adbc.arpemsbackup.restore_log=true"
        with pytest.raises(ValidationError, match="restore_log=true"):
            self._request({"database": "", "connect_string": connect_string})

    def test_without_files_in_options_server_still_required(self):
        with pytest.raises(ValidationError, match="needs 'server'"):
            self._request({"database": "", "connect_string": "adbc.arpemsbackup.read_mode=changes"})

    def test_log_backups_with_physical(self):
        request = self._request(
            {"server": "/var/opt/mssql/backup", "database": "sales_full.bak;sales_log_*.trn"},
            method="Physical",
        )
        assert request.options.method.value == "Physical"


class TestPreview:
    @pytest.mark.asyncio
    async def test_log_backups_command_and_explanation(self):
        _content, structured = await _handler()("fastbcp_preview_export", {
            "source": {"type": "backup_mssql", "server": "/var/opt/mssql/backup",
                       "database": "sales_full.bak;sales_diff.bak;sales_log_*.trn",
                       "schema": "dbo", "table": "orders"},
            "output": {"format": "parquet", "directory": "/export/orders"},
            "options": {"method": "Physical", "degree": 8},
        })
        assert structured["status"] == "ok", structured
        command = structured["command"]
        assert command[command.index("--sourcedatabase") + 1] == "sales_full.bak;sales_diff.bak;sales_log_*.trn"
        assert "end of the last one" in structured["explanation"]
        jsonschema.validate(structured, PREVIEW_OUTPUT_SCHEMA)

    @pytest.mark.asyncio
    async def test_changes_not_auto_physical(self):
        _content, structured = await _handler()("fastbcp_preview_export", {
            "source": {"type": "backup_mssql", "database": "", "connect_string": CHANGES_CONNECT_STRING,
                       "schema": "dbo", "table": "orders"},
            "output": {"format": "parquet", "directory": "/export/orders_changes",
                       "file_output": "orders_changes.parquet"},
        })
        assert structured["status"] == "ok", structured
        assert "auto_parallelism" not in structured
        command = structured["command"]
        assert command[command.index("--parallelmethod") + 1] == "None"
        assert command[command.index("--sourceconnectstring") + 1] == CHANGES_CONNECT_STRING
        assert "--sourceserver" not in command and "--sourcedatabase" not in command
        assert "changes of table dbo.orders (changes)" in structured["explanation"]

    @pytest.mark.asyncio
    async def test_workflow_tip_mentions_log_backups(self):
        content = await _handler()("fastbcp_info", {
            "action": "workflow", "source_type": "backup_mssql", "output_format": "parquet",
        })
        text = content[0].text
        for fragment in (".trn", "FASTBCP_APPLY_SOURCEDB_LOGS", "restore_log", "read_mode", "net_changes"):
            assert fragment in text, fragment
