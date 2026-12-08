"""Tests for LakeXpress command builder."""

from pathlib import Path
from unittest.mock import Mock, patch
import subprocess
import sys

import pytest
from pydantic import ValidationError

from src.lakexpress.command_builder import (
    CommandBuilder,
    LakeXpressError,
    get_supported_capabilities,
    suggest_workflow,
)
from src.base.command_builder import ArpeToolError
from src.lakexpress.validators import (
    LakeXpressRequest,
    CommandType,
)
from src.base.version_detector import ToolVersion

# Windows has no execute permission bit: os.access(path, os.X_OK) is true for any existing file.
NO_EXECUTE_BIT = pytest.mark.skipif(sys.platform == "win32", reason="no execute permission bit on Windows")


@pytest.fixture
def mock_binary(tmp_path):
    """Create a mock LakeXpress binary."""
    binary = tmp_path / "LakeXpress"
    binary.write_text("#!/bin/bash\necho 'mock binary'")
    binary.chmod(0o755)
    return str(binary)


@pytest.fixture
def command_builder(mock_binary):
    """Create a CommandBuilder with mock binary."""
    with patch("src.lakexpress.command_builder.BaseVersionDetector") as MockDetector:
        mock_detector = MockDetector.return_value
        mock_detector.detect.return_value = ToolVersion(parts=(0, 2, 8))
        mock_detector.capabilities = Mock()
        mock_detector.capabilities.source_databases = frozenset(
            ["sqlserver", "postgresql", "oracle", "mysql", "mariadb"]
        )
        mock_detector.capabilities.log_databases = frozenset(
            ["sqlserver", "postgresql", "mysql", "mariadb", "sqlite", "duckdb"]
        )
        mock_detector.capabilities.storage_backends = frozenset(
            ["local", "s3", "s3compatible", "gcs", "azure_adls", "onelake"]
        )
        mock_detector.capabilities.publish_targets = frozenset(
            [
                "snowflake",
                "databricks",
                "fabric",
                "bigquery",
                "motherduck",
                "glue",
                "ducklake",
            ]
        )
        mock_detector.capabilities.compression_types = frozenset(
            ["Zstd", "Snappy", "Gzip", "Lz4", "None"]
        )
        mock_detector.capabilities.commands = frozenset(
            ["logdb_init", "config_create", "sync", "status", "cleanup"]
        )
        mock_detector.capabilities.supports_no_banner = True
        mock_detector.capabilities.supports_version_flag = True
        mock_detector.capabilities.supports_incremental = True
        mock_detector.capabilities.supports_cleanup = True
        builder = CommandBuilder(mock_binary)
    return builder


class TestCommandBuilder:
    """Tests for CommandBuilder class."""

    def test_init_with_valid_binary(self, mock_binary):
        """Test initialization with valid binary."""
        with patch("src.lakexpress.command_builder.BaseVersionDetector"):
            builder = CommandBuilder(mock_binary)
        assert builder.binary_path == Path(mock_binary)

    def test_init_with_nonexistent_binary(self):
        """Test initialization with nonexistent binary enters preview-only mode."""
        builder = CommandBuilder("/nonexistent/path/LakeXpress")
        assert builder._preview_only is True

    @NO_EXECUTE_BIT
    def test_init_with_non_executable_binary(self, tmp_path):
        """Test initialization with non-executable binary enters preview-only mode."""
        binary = tmp_path / "LakeXpress"
        binary.write_text("not executable")
        binary.chmod(0o644)

        builder = CommandBuilder(str(binary))
        assert builder._preview_only is True

    def test_build_logdb_init(self, command_builder):
        """Legacy logdb_init request routes to the 0.4.0+ lxdb init subcommand."""
        request = LakeXpressRequest(
            command=CommandType.LOGDB_INIT,
            logdb_init={"auth_file": "auth.json", "log_db_auth_id": "export_db"},
        )
        command = command_builder.build_command(request)

        assert command[0] == str(command_builder.binary_path)
        assert command[1] == "lxdb"
        assert command[2] == "init"
        assert "-a" in command
        idx = command.index("-a")
        assert command[idx + 1] == "auth.json"
        assert "--lxdb_auth_id" in command
        idx = command.index("--lxdb_auth_id")
        assert command[idx + 1] == "export_db"

    def test_build_logdb_drop_with_confirm(self, command_builder):
        """Test building logdb drop command with confirm."""
        request = LakeXpressRequest(
            command=CommandType.LOGDB_DROP,
            logdb_drop={
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
                "confirm": True,
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "lxdb"
        assert command[2] == "drop"
        assert "--confirm" in command

    def test_build_logdb_truncate_with_sync_id(self, command_builder):
        """Test building logdb truncate with sync_id."""
        request = LakeXpressRequest(
            command=CommandType.LOGDB_TRUNCATE,
            logdb_truncate={
                "auth_file": "auth.json",
                "log_db_auth_id": "db",
                "sync_id": "my-sync",
                "confirm": True,
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "lxdb"
        assert command[2] == "truncate"
        assert "--sync_id" in command
        idx = command.index("--sync_id")
        assert command[idx + 1] == "my-sync"
        assert "--confirm" in command

    def test_build_logdb_release_locks(self, command_builder):
        """Test building logdb release-locks command."""
        request = LakeXpressRequest(
            command=CommandType.LOGDB_RELEASE_LOCKS,
            logdb_release_locks={
                "auth_file": "auth.json",
                "log_db_auth_id": "db",
                "max_age_hours": 24,
                "table_id": "table-123",
                "confirm": True,
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "lxdb"
        assert command[2] == "release-locks"
        assert "--max_age_hours" in command
        idx = command.index("--max_age_hours")
        assert command[idx + 1] == "24"
        assert "--table_id" in command
        assert "--confirm" in command

    def test_build_config_create_basic(self, command_builder):
        """Test building basic config create command."""
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
                "source_db_auth_id": "source_db",
                "output_dir": "/tmp/exports",
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "config"
        assert command[2] == "create"
        assert "--source_db_auth_id" in command
        idx = command.index("--source_db_auth_id")
        assert command[idx + 1] == "source_db"
        assert "--output_dir" in command
        idx = command.index("--output_dir")
        assert command[idx + 1] == "/tmp/exports"

    def test_build_config_create_all_params(self, command_builder):
        """Test building config create with many parameters."""
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
                "source_db_auth_id": "source_db",
                "source_db_name": "mydb",
                "source_schema_name": "sales,hr",
                "include": "orders*,customers*",
                "exclude": "*_tmp",
                "min_rows": 100,
                "max_rows": 1000000,
                "output_dir": "/tmp/exports",
                "fastbcp_dir_path": "/opt/fastbcp",
                "fastbcp_p": 4,
                "n_jobs": 2,
                "compression_type": "Zstd",
                "large_table_threshold": 500000,
                "publish_target": "snowflake_cred",
                "publish_method": "external",
                "publish_database_name": "analytics",
                "publish_schema_pattern": "{schema}",
                "publish_table_pattern": "{table}",
                "no_views": True,
                "pk_constraints": True,
                "generate_metadata": True,
                "sync_id": "my-sync",
                "error_action": "continue",
                "env_name": "production",
            },
        )
        command = command_builder.build_command(request)

        assert "--source_db_name" in command
        assert "--source_schema_name" in command
        assert "-i" in command
        assert "-e" in command
        assert "--min_rows" in command
        assert "--max_rows" in command
        assert "--fastbcp_dir_path" in command
        assert "-p" in command
        assert "--n_jobs" in command
        assert "--compression_type" in command
        assert "--large_table_threshold" in command
        assert "--publish_target" in command
        assert "--publish_method" in command
        assert "--publish_database_name" in command
        assert "--publish_schema_pattern" in command
        assert "--publish_table_pattern" in command
        assert "--no_views" in command
        assert "--pk_constraints" in command
        assert "--generate_metadata" in command
        assert "--sync_id" in command
        assert "--error_action" in command
        assert "--env_name" in command

    def test_build_config_create_incremental(self, command_builder):
        """Test building config create with incremental tables."""
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
                "source_db_auth_id": "source_db",
                "output_dir": "/tmp/exports",
                "incremental_table": [
                    "sales.orders:updated_at:datetime",
                    "sales.items:id:int",
                ],
                "incremental_safety_lag": 300,
            },
        )
        command = command_builder.build_command(request)

        # Each incremental_table gets its own --incremental_table flag
        inc_count = command.count("--incremental_table")
        assert inc_count == 2
        assert "--incremental_safety_lag" in command
        idx = command.index("--incremental_safety_lag")
        assert command[idx + 1] == "300"

    def test_build_config_delete(self, command_builder):
        """Test building config delete command."""
        request = LakeXpressRequest(
            command=CommandType.CONFIG_DELETE,
            config_delete={
                "auth_file": "auth.json",
                "log_db_auth_id": "db",
                "sync_id": "my-sync",
                "confirm": True,
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "config"
        assert command[2] == "delete"
        assert "--sync_id" in command
        assert "--confirm" in command

    def test_build_config_list(self, command_builder):
        """Test building config list command."""
        request = LakeXpressRequest(
            command=CommandType.CONFIG_LIST,
            config_list={
                "auth_file": "auth.json",
                "log_db_auth_id": "db",
                "env_name": "production",
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "config"
        assert command[2] == "list"
        assert "--env_name" in command
        idx = command.index("--env_name")
        assert command[idx + 1] == "production"

    def test_build_sync(self, command_builder):
        """Test building sync command."""
        request = LakeXpressRequest(
            command=CommandType.SYNC,
            sync={"sync_id": "my-sync"},
        )
        command = command_builder.build_command(request)

        assert command[1] == "sync"
        assert "--sync_id" in command
        idx = command.index("--sync_id")
        assert command[idx + 1] == "my-sync"

    def test_build_sync_with_resume(self, command_builder):
        """Test building sync command with resume flag."""
        request = LakeXpressRequest(
            command=CommandType.SYNC,
            sync={
                "sync_id": "my-sync",
                "resume": True,
                "run_id": "run-001",
                "auth_file": "auth.json",
            },
        )
        command = command_builder.build_command(request)

        assert "--resume" in command
        assert "--run_id" in command
        assert "-a" in command

    def test_build_sync_with_quiet_fbcp(self, command_builder):
        """Test building sync command with quiet_fbcp flag."""
        request = LakeXpressRequest(
            command=CommandType.SYNC,
            sync={"sync_id": "my-sync", "quiet_fbcp": True},
        )
        command = command_builder.build_command(request)

        assert "--quiet_fbcp" in command

    def test_build_sync_does_not_emit_env_name(self, command_builder):
        """sync does not accept --env_name (only config create/list do)."""
        request = LakeXpressRequest(
            command=CommandType.SYNC,
            sync={"sync_id": "my-sync", "env_name": "production"},
        )
        command = command_builder.build_command(request)

        assert "--env_name" not in command

    def test_build_run_does_not_emit_env_name(self, command_builder):
        """run does not accept --env_name (only config create/list do)."""
        request = LakeXpressRequest(
            command=CommandType.RUN,
            run={"config": "config.yaml", "env_name": "production"},
        )
        command = command_builder.build_command(request)

        assert "--env_name" not in command

    def test_build_sync_export(self, command_builder):
        """Test building sync[export] command."""
        request = LakeXpressRequest(
            command=CommandType.SYNC_EXPORT,
            sync_export={
                "sync_id": "my-sync",
                "fastbcp_dir_path": "/opt/fastbcp",
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "sync[export]"
        assert "--sync_id" in command
        assert "--fastbcp_dir_path" in command

    def test_build_sync_export_with_quiet_fbcp(self, command_builder):
        """Test building sync[export] command with quiet_fbcp flag."""
        request = LakeXpressRequest(
            command=CommandType.SYNC_EXPORT,
            sync_export={"sync_id": "my-sync", "quiet_fbcp": True},
        )
        command = command_builder.build_command(request)

        assert command[1] == "sync[export]"
        assert "--quiet_fbcp" in command

    def test_build_sync_publish(self, command_builder):
        """Test building sync[publish] command."""
        request = LakeXpressRequest(
            command=CommandType.SYNC_PUBLISH,
            sync_publish={
                "sync_id": "my-sync",
                "run_id": "run-001",
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "sync[publish]"
        assert "--sync_id" in command
        assert "--run_id" in command

    def test_build_run(self, command_builder):
        """Test building run command."""
        request = LakeXpressRequest(
            command=CommandType.RUN,
            run={
                "config": "config.yaml",
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "run"
        assert "-c" in command
        idx = command.index("-c")
        assert command[idx + 1] == "config.yaml"
        assert "-a" in command
        assert "--lxdb_auth_id" in command

    def test_build_status(self, command_builder):
        """Test building status command."""
        request = LakeXpressRequest(
            command=CommandType.STATUS,
            status={
                "auth_file": "auth.json",
                "log_db_auth_id": "db",
                "sync_id": "my-sync",
                "verbose": True,
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "status"
        assert "--sync_id" in command
        assert "--verbose" in command

    def test_build_cleanup(self, command_builder):
        """Test building cleanup command."""
        request = LakeXpressRequest(
            command=CommandType.CLEANUP,
            cleanup={
                "auth_file": "auth.json",
                "log_db_auth_id": "db",
                "sync_id": "my-sync",
                "older_than": "7d",
                "status": "failed",
                "dry_run": True,
            },
        )
        command = command_builder.build_command(request)

        assert command[1] == "cleanup"
        assert "--sync_id" in command
        assert "--older-than" in command
        idx = command.index("--older-than")
        assert command[idx + 1] == "7d"
        assert "--status" in command
        idx = command.index("--status")
        assert command[idx + 1] == "failed"
        assert "--dry-run" in command

    def test_build_global_options(self, command_builder):
        """Test global options are appended correctly."""
        request = LakeXpressRequest(
            command=CommandType.LOGDB_INIT,
            logdb_init={
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
                "log_level": "DEBUG",
                "log_dir": "/tmp/logs",
                "no_progress": True,
                "no_banner": True,
            },
        )
        command = command_builder.build_command(request)

        assert "--log_level" in command
        idx = command.index("--log_level")
        assert command[idx + 1] == "DEBUG"
        assert "--log_dir" in command
        idx = command.index("--log_dir")
        assert command[idx + 1] == "/tmp/logs"
        assert "--no_progress" in command
        assert "--no_banner" in command

    def test_format_command_display(self, command_builder):
        """Test formatting command for display."""
        request = LakeXpressRequest(
            command=CommandType.LOGDB_INIT,
            logdb_init={"auth_file": "auth.json", "log_db_auth_id": "export_db"},
        )
        command = command_builder.build_command(request)
        display = command_builder.format_command_display(command)

        assert "-a auth.json" in display
        assert "--lxdb_auth_id export_db" in display
        assert " \\\n  " in display

    def test_get_version_method(self, command_builder):
        """Test get_version returns structured info."""
        info = command_builder.get_version()

        assert "version" in info
        assert "detected" in info
        assert "binary_path" in info
        assert "capabilities" in info
        assert "source_databases" in info["capabilities"]
        assert "log_databases" in info["capabilities"]
        assert "storage_backends" in info["capabilities"]
        assert "publish_targets" in info["capabilities"]
        assert "compression_types" in info["capabilities"]
        assert "supports_no_banner" in info["capabilities"]
        assert "supports_incremental" in info["capabilities"]
        assert "supports_cleanup" in info["capabilities"]

    def test_version_detector_property(self, command_builder):
        """Test version_detector property is accessible."""
        assert command_builder.version_detector is not None

    @patch("subprocess.run")
    def test_execute_command_success(self, mock_run, command_builder):
        """Test successful command execution."""
        mock_result = Mock()
        mock_result.returncode = 0
        mock_result.stdout = "Sync completed successfully"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        command = [str(command_builder.binary_path), "--help"]
        return_code, stdout, stderr = command_builder.execute_command(
            command, timeout=10
        )

        assert return_code == 0
        assert "success" in stdout.lower()
        mock_run.assert_called_once()

    @patch("subprocess.run")
    def test_execute_command_failure(self, mock_run, command_builder):
        """Test failed command execution."""
        mock_result = Mock()
        mock_result.returncode = 1
        mock_result.stdout = ""
        mock_result.stderr = "Connection failed"
        mock_run.return_value = mock_result

        command = [str(command_builder.binary_path), "--help"]
        return_code, stdout, stderr = command_builder.execute_command(
            command, timeout=10
        )

        assert return_code == 1
        assert "failed" in stderr.lower()

    @patch("subprocess.run")
    def test_execute_command_timeout(self, mock_run, command_builder):
        """Test command execution timeout."""
        mock_run.side_effect = subprocess.TimeoutExpired(cmd="test", timeout=1)

        command = [str(command_builder.binary_path), "--help"]
        with pytest.raises(ArpeToolError) as exc_info:
            command_builder.execute_command(command, timeout=1)

        assert "timed out" in str(exc_info.value).lower()

    @patch("subprocess.run")
    def test_execute_command_with_logging(self, mock_run, command_builder, tmp_path):
        """Test command execution with log saving."""
        mock_result = Mock()
        mock_result.returncode = 0
        mock_result.stdout = "Success"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        log_dir = tmp_path / "logs"
        command = [str(command_builder.binary_path), "--help"]
        command_builder.execute_command(command, timeout=10, log_dir=log_dir)

        assert log_dir.exists()
        log_files = list(log_dir.glob("lakexpress_*.log"))
        assert len(log_files) == 1

        log_content = log_files[0].read_text()
        assert "LakeXpress Execution Log" in log_content
        assert "Return Code: 0" in log_content


class TestLakeXpress065:
    """--unbounded_number_type (0.6.5) and --license_file."""

    BASE = {
        "auth_file": "auth.json",
        "log_db_auth_id": "export_db",
        "source_db_auth_id": "source_oracle",
        "target_storage_id": "s3_01",
    }

    @pytest.mark.parametrize("value", ["decimal", "varchar", "decimal_strict"])
    def test_unbounded_number_type_flag(self, command_builder, value):
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={
                **self.BASE,
                "publish_target": "snowflake_prod",
                "unbounded_number_type": value,
            },
        )
        command = command_builder.build_command(request)
        assert command[command.index("--unbounded_number_type") + 1] == value

    def test_unbounded_number_type_absent_by_default(self, command_builder):
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE, config_create=self.BASE
        )
        assert "--unbounded_number_type" not in command_builder.build_command(request)

    def test_unbounded_number_type_rejects_unknown_value(self):
        with pytest.raises(ValueError):
            LakeXpressRequest(
                command=CommandType.CONFIG_CREATE,
                config_create={
                    **self.BASE,
                    "publish_target": "snowflake_prod",
                    "unbounded_number_type": "text",
                },
            )

    @pytest.mark.parametrize("value", ["varchar", "decimal_strict"])
    def test_non_default_value_needs_publish_target(self, value):
        with pytest.raises(ValueError, match="requires publish_target"):
            LakeXpressRequest(
                command=CommandType.CONFIG_CREATE,
                config_create={**self.BASE, "unbounded_number_type": value},
            )

    def test_decimal_allowed_without_publish_target(self, command_builder):
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={**self.BASE, "unbounded_number_type": "decimal"},
        )
        assert "--unbounded_number_type" in command_builder.build_command(request)

    def test_license_file_on_config_create(self, command_builder):
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={**self.BASE, "license_file": "/opt/lx/license.lic"},
        )
        command = command_builder.build_command(request)
        assert command[command.index("--license_file") + 1] == "/opt/lx/license.lic"
        assert "--license" not in command

    def test_license_file_on_sync(self, command_builder):
        request = LakeXpressRequest(
            command=CommandType.SYNC,
            sync={
                "sync_id": "my-sync",
                "auth_file": "auth.json",
                "log_db_auth_id": "export_db",
                "license_file": "/opt/lx/license.lic",
            },
        )
        command = command_builder.build_command(request)
        assert command[command.index("--license_file") + 1] == "/opt/lx/license.lic"

    def test_license_text_still_uses_license_flag(self, command_builder):
        request = LakeXpressRequest(
            command=CommandType.CONFIG_CREATE,
            config_create={**self.BASE, "license": "LICENSE-TEXT"},
        )
        command = command_builder.build_command(request)
        assert command[command.index("--license") + 1] == "LICENSE-TEXT"
        assert "--license_file" not in command

    def test_workflow_notes_license_and_adbc(self):
        workflow = suggest_workflow("postgresql", "s3", "snowflake")
        notes = " ".join(workflow["notes"])
        assert "license" in notes
        assert '"use_adbc": false' in notes
        assert "unbounded_number_type" not in notes

    def test_workflow_notes_oracle_to_snowflake(self):
        notes = " ".join(suggest_workflow("oracle", "s3", "snowflake")["notes"])
        assert '"use_adbc": true' in notes
        assert "--unbounded_number_type" in notes

    def test_workflow_notes_snowflake_066_068(self):
        notes = " ".join(suggest_workflow("oracle", "s3", "snowflake")["notes"])
        assert "TIMEZONE = 'UTC'" in notes
        assert "0.6.8" in notes and "watermark" in notes

    def test_workflow_notes_watermark_only_with_publish_target(self):
        notes = " ".join(suggest_workflow("postgresql", "s3")["notes"])
        assert "watermark" not in notes
        assert "TIMEZONE" not in notes
        notes = " ".join(suggest_workflow("postgresql", "s3", "glue")["notes"])
        assert "watermark" in notes
        assert "TIMEZONE" not in notes

    def test_workflow_notes_oracle_without_snowflake(self):
        notes = " ".join(suggest_workflow("oracle", "s3", "glue")["notes"])
        assert '"use_adbc": true' in notes
        assert "unbounded_number_type" not in notes

    def test_workflow_notes_oracle_needs_catalog_role_for_rowid(self):
        notes = " ".join(suggest_workflow("oracle", "s3")["notes"])
        assert "SELECT_CATALOG_ROLE" in notes
        assert "DBA_EXTENTS" in notes
        assert "None::1" in notes
        # 0.6.9 splits a large incremental table too: the role is then needed
        assert "0.6.9+ splits it with Rowid" in notes
        assert "--fastbcp_p 1 do not need the role" in notes
        assert "later versions" not in notes

    def test_workflow_notes_catalog_role_only_for_oracle(self):
        notes = " ".join(suggest_workflow("postgresql", "s3")["notes"])
        assert "SELECT_CATALOG_ROLE" not in notes

    @pytest.mark.parametrize(
        "source,method",
        [("postgresql", "Ctid"), ("sqlserver", "Physloc"), ("oracle", "Rowid")],
    )
    def test_workflow_notes_large_incremental_split_from_069(self, source, method):
        notes = suggest_workflow(source, "s3")["notes"]
        note = next(n for n in notes if "--incremental_table between" in n)
        assert note.startswith("LakeXpress 0.6.9+")
        assert f"with the {method} method" in note
        assert "one file per thread" in note
        assert "'SCHEMA.TABLE:None::1'" in note

    @pytest.mark.parametrize(
        "source", ["mysql", "mariadb", "saphana", "teradata", "db2", "netezza"]
    )
    def test_workflow_notes_no_incremental_split_without_row_locator(self, source):
        """No row locator (Netezza splits by data slice): nothing changes in 0.6.9."""
        notes = " ".join(suggest_workflow(source, "s3")["notes"])
        assert "--incremental_table between" not in notes
        assert "sends --method Physical" not in notes


class TestLakeXpress0610To0616:
    """Workflow notes and capabilities for LakeXpress 0.6.10 - 0.6.16."""

    @pytest.mark.parametrize(
        "source,locator",
        [("postgresql", "Ctid"), ("sqlserver", "Physloc"), ("oracle", "Rowid")],
    )
    def test_physical_method_from_0616(self, source, locator):
        notes = suggest_workflow(source, "s3")["notes"]
        note = next(n for n in notes if "sends --method Physical" in n)
        assert note.startswith("LakeXpress 0.6.16+")
        assert f"resolves it to {locator}" in note
        assert f"up to 0.6.15 it sent {locator} by name" in note
        assert f"{locator} is still accepted and sent as Physical" in note
        assert "set Physical from 0.6.14" in note
        assert "every 0.6 version" not in note

    def test_oracle_rowid_note_mentions_physical(self):
        notes = " ".join(suggest_workflow("oracle", "s3")["notes"])
        assert "sent as Physical from LakeXpress 0.6.16" in notes
        assert "SELECT_CATALOG_ROLE" in notes

    @pytest.mark.parametrize("source", ["db2", "netezza"])
    def test_new_sources_notes(self, source):
        notes = " ".join(suggest_workflow(source, "local")["notes"])
        assert "0.6.14+" in notes
        assert f'"ds_type": "{source}"' in notes
        assert "exits 13" in notes
        # no ADBC default note meant for SQL Server / PostgreSQL / Teradata
        assert "LakeXpress 0.6.3+ extracts this source" not in notes

    def test_db2_notes(self):
        notes = " ".join(suggest_workflow("db2", "local")["notes"])
        assert "adbc_db2" in notes
        assert "refused (exit 10)" in notes
        assert "older than 1.7.0" in notes and "exit 34" in notes
        assert "one stream" in notes
        assert "SELECT_CATALOG_ROLE" not in notes

    def test_netezza_notes(self):
        notes = " ".join(suggest_workflow("netezza", "local")["notes"])
        assert "not yet run by LakeXpress against a Netezza server" in notes
        assert "adbc_netezza" in notes and "nzsql" in notes
        assert "data slice" in notes

    def test_storage_rights_note_for_cloud_only(self):
        notes = " ".join(suggest_workflow("postgresql", "s3")["notes"])
        assert "s3:DeleteObject" in notes
        assert "0.6.11" in notes
        notes = " ".join(suggest_workflow("postgresql", "local")["notes"])
        assert "s3:DeleteObject" not in notes

    def test_partitioned_methods_note(self):
        notes = " ".join(suggest_workflow("postgresql", "local")["notes"])
        assert "0.6.11 to 0.6.14 fail every DataDriven or Timepartition" in notes
        assert "0.6.15+" in notes

    def test_incremental_layout_note(self):
        notes = " ".join(suggest_workflow("oracle", "local")["notes"])
        assert "<sub_path>/<schema>/<table>/<run folder>/" in notes

    @pytest.mark.parametrize("target", ["motherduck", "ducklake"])
    def test_lz4raw_note_for_duckdb_targets(self, target):
        notes = " ".join(suggest_workflow("postgresql", "s3", target)["notes"])
        assert "Lz4Raw" in notes

    def test_no_lz4raw_note_for_snowflake(self):
        notes = " ".join(suggest_workflow("postgresql", "s3", "snowflake")["notes"])
        assert "Lz4Raw" not in notes

    def test_motherduck_partition_folders_note(self):
        notes = " ".join(suggest_workflow("postgresql", "s3", "motherduck")["notes"])
        assert "No files found" in notes
        assert "0.6.16" in notes
        notes = " ".join(suggest_workflow("postgresql", "s3", "ducklake")["notes"])
        assert "No files found" not in notes

    def test_parallelism_note_methods(self):
        note = suggest_workflow("postgresql", "local")["parallelism_note"]
        assert "Physical" in note
        assert "DBPartition" in note
        assert "PhysLoc" not in note
        assert "sent as Physical from LakeXpress 0.6.16" in note
        assert "-N" in note

    def test_capabilities_list_new_sources_and_lz4raw(self):
        caps = get_supported_capabilities()
        sources = " ".join(caps["Source Databases"])
        assert "(db2, 0.6.14+" in sources
        assert "(netezza, 0.6.14+" in sources
        assert any(c.startswith("Lz4Raw (0.6.16+") for c in caps["Compression Types"])


class TestPreview0616:
    """Command building for the 0.6.16 options."""

    def _config_create(self, **kwargs):
        params = {
            "auth_file": "auth.json",
            "log_db_auth_id": "lxdb",
            "source_db_auth_id": "src",
            "output_dir": "/data/out",
        }
        params.update(kwargs)
        return LakeXpressRequest(command="config_create", config_create=params)

    def test_lz4raw_passed(self):
        builder = CommandBuilder("/nonexistent/LakeXpress")
        cmd = builder.build_command(self._config_create(compression_type="Lz4Raw"))
        i = cmd.index("--compression_type")
        assert cmd[i + 1] == "Lz4Raw"

    @pytest.mark.parametrize("degree", [0, -2, -1023, 1023])
    def test_core_relative_degree_passed(self, degree):
        builder = CommandBuilder("/nonexistent/LakeXpress")
        cmd = builder.build_command(self._config_create(fastbcp_p=degree))
        i = cmd.index("-p")
        assert cmd[i + 1] == str(degree)

    @pytest.mark.parametrize("degree", [-1024, 1024])
    def test_degree_out_of_range_refused(self, degree):
        with pytest.raises(ValidationError):
            self._config_create(fastbcp_p=degree)


class TestHelperFunctions:
    """Tests for helper functions."""

    def test_get_supported_capabilities(self):
        """Test getting supported capabilities."""
        caps = get_supported_capabilities()

        assert isinstance(caps, dict)
        assert "Source Databases" in caps
        assert "Log Databases" in caps
        assert "Storage Backends" in caps
        assert "Publishing Targets" in caps
        assert "Compression Types" in caps
        assert "Commands" in caps

        assert len(caps["Source Databases"]) == 9  # 0.4.0 Teradata, 0.6.14 Db2 and Netezza
        assert len(caps["Log Databases"]) == 6
        assert len(caps["Storage Backends"]) == 6
        assert len(caps["Publishing Targets"]) == 8  # 0.4.0 adds Redshift
        assert len(caps["Compression Types"]) == 6  # Lz4Raw from 0.6.16
        assert any("teradata" in db.lower() for db in caps["Source Databases"])
        assert any("redshift" in pt.lower() for pt in caps["Publishing Targets"])

    def test_get_supported_capabilities_includes_saphana(self):
        """Test that SAP HANA appears in get_supported_capabilities output."""
        caps = get_supported_capabilities()
        assert any("saphana" in db.lower() for db in caps["Source Databases"])

    def test_suggest_workflow_local_no_publish(self):
        """Test workflow suggestion for local export without publishing."""
        workflow = suggest_workflow("postgresql", "local")

        assert workflow["source_type"] == "postgresql"
        assert workflow["destination"] == "local"
        assert workflow["publish_target"] is None
        assert len(workflow["steps"]) >= 3

        # Should have lxdb init (0.4.0+), config create, sync[export], status
        commands = [s["command"] for s in workflow["steps"]]
        assert "lxdb init" in commands
        assert "config create" in commands

    def test_suggest_workflow_s3_with_publish(self):
        """Test workflow suggestion for S3 export with publishing."""
        workflow = suggest_workflow("sqlserver", "s3", "snowflake")

        assert workflow["publish_target"] == "snowflake"
        assert len(workflow["steps"]) >= 4

        # Should include sync (full) option
        commands = [s["command"] for s in workflow["steps"]]
        assert "sync" in commands

    def test_suggest_workflow_examples_contain_source(self):
        """Test that workflow examples reference the source type."""
        workflow = suggest_workflow("oracle", "azure_adls", "databricks")

        # Config create step should mention storage
        config_step = next(
            s for s in workflow["steps"] if s["command"] == "config create"
        )
        assert (
            "azure_adls" in config_step["example"]
            or "storage" in config_step["description"]
        )
