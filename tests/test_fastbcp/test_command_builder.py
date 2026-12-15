"""Tests for FastBCP command builder."""

from pathlib import Path
from unittest.mock import Mock, patch
import subprocess
import sys

import pytest

from src.fastbcp.command_builder import (
    CommandBuilder,
    FastBCPError,
)
from src.base.command_builder import ArpeToolError
from src.fastbcp.command_builder import get_supported_formats, suggest_parallelism_method
from src.fastbcp.validators import ExportRequest
from src.base.version_detector import ToolVersion

# Windows has no execute permission bit: os.access(path, os.X_OK) is true for any existing file.
NO_EXECUTE_BIT = pytest.mark.skipif(sys.platform == "win32", reason="no execute permission bit on Windows")


@pytest.fixture
def mock_binary(tmp_path):
    """Create a mock FastBCP binary."""
    binary = tmp_path / "FastBCP"
    binary.write_text("#!/bin/bash\necho 'mock binary'")
    binary.chmod(0o755)
    return str(binary)


@pytest.fixture
def command_builder(mock_binary):
    """Create a CommandBuilder with mock binary."""
    with patch("src.fastbcp.command_builder.BaseVersionDetector") as MockDetector:
        mock_detector = MockDetector.return_value
        mock_detector.detect.return_value = ToolVersion(parts=(0, 29, 1, 0))
        mock_detector.capabilities = Mock()
        mock_detector.capabilities.source_types = frozenset(["pgsql", "mssql"])
        mock_detector.capabilities.output_formats = frozenset(["csv", "parquet"])
        mock_detector.capabilities.parallelism_methods = frozenset(["None", "Ctid"])
        mock_detector.capabilities.storage_targets = frozenset(["local", "s3"])
        mock_detector.capabilities.supports_nobanner = True
        mock_detector.capabilities.supports_version_flag = True
        mock_detector.capabilities.supports_cloud_profile = True
        mock_detector.capabilities.supports_merge = True
        builder = CommandBuilder(mock_binary)
    return builder


@pytest.fixture
def sample_request():
    """Create a sample export request."""
    return ExportRequest(
        source={
            "type": "pgsql",
            "server": "localhost:5432",
            "database": "sourcedb",
            "schema": "public",
            "table": "users",
            "user": "sourceuser",
            "password": "sourcepass",
        },
        output={
            "format": "csv",
            "file_output": "/tmp/users.csv",
        },
        options={
            "method": "Ctid",
            "degree": 4,
        },
    )


class TestCommandBuilder:
    """Tests for CommandBuilder class."""

    def test_init_with_valid_binary(self, mock_binary):
        """Test initialization with valid binary."""
        with patch("src.fastbcp.command_builder.BaseVersionDetector"):
            builder = CommandBuilder(mock_binary)
        assert builder.binary_path == Path(mock_binary)

    def test_init_with_nonexistent_binary_enters_preview_mode(self):
        """Test initialization with nonexistent binary enters preview-only mode."""
        builder = CommandBuilder("/nonexistent/path/FastBCP")
        assert builder._preview_only is True

    @NO_EXECUTE_BIT
    def test_init_with_non_executable_binary_enters_preview_mode(self, tmp_path):
        """Test initialization with non-executable binary enters preview-only mode."""
        binary = tmp_path / "FastBCP"
        binary.write_text("not executable")
        binary.chmod(0o644)

        builder = CommandBuilder(str(binary))
        assert builder._preview_only is True

    def test_preview_only_get_version(self):
        """Test get_version in preview-only mode returns expected structure."""
        builder = CommandBuilder("/nonexistent/path/FastBCP")
        info = builder.get_version()
        assert info["preview_only"] is True
        assert info["version"] is None
        assert info["detected"] is False
        assert "Set binary path" in info["message"]
        assert "https://arpe.io" in info["message"]
        assert "capabilities" in info
        # Should have capabilities from latest registry entry
        assert len(info["capabilities"]["source_types"]) > 0

    def test_preview_only_execute_command_raises(self):
        """Test execute_command raises ArpeToolError in preview-only mode."""
        builder = CommandBuilder("/nonexistent/path/FastBCP")
        with pytest.raises(ArpeToolError) as exc_info:
            builder.execute_command(["test"], timeout=10)
        assert "Execution requires the" in str(exc_info.value)
        assert "https://arpe.io" in str(exc_info.value)

    def test_preview_only_build_command_works(self):
        """Test build_command works in preview-only mode."""
        builder = CommandBuilder("/nonexistent/path/FastBCP")
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "testdb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )
        command = builder.build_command(request)
        assert isinstance(command, list)
        assert command[0] == str(Path("/nonexistent/path/FastBCP"))

    def test_build_command_basic(self, command_builder, sample_request):
        """Test building a basic export command."""
        command = command_builder.build_command(sample_request)

        assert isinstance(command, list)
        assert command[0] == str(command_builder.binary_path)

        # Check source parameters
        assert "--sourceconnectiontype" in command
        assert "pgsql" in command
        assert "--sourceserver" in command
        assert "localhost:5432" in command
        assert "--sourceuser" in command
        assert "sourceuser" in command
        assert "--sourcepassword" in command
        assert "sourcepass" in command
        assert "--sourcedatabase" in command
        assert "sourcedb" in command
        assert "--sourceschema" in command
        assert "public" in command
        assert "--sourcetable" in command
        assert "users" in command

        # Check output parameters. FastBCP has no --format flag; the format is
        # carried by the --fileoutput extension.
        assert "--format" not in command
        assert "--fileoutput" in command
        assert "/tmp/users.csv" in command

        # Check options. FastBCP has no --loadmode flag.
        assert "--parallelmethod" in command
        assert "Ctid" in command
        assert "--paralleldegree" in command
        assert "4" in command
        assert "--loadmode" not in command

    def test_build_command_with_query(self, command_builder):
        """Test building command with query instead of table."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "query": "SELECT * FROM users WHERE active = true",
                "user": "sourceuser",
                "password": "sourcepass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )

        command = command_builder.build_command(request)

        assert "--query" in command
        query_idx = command.index("--query")
        assert "SELECT * FROM users WHERE active = true" in command[query_idx + 1]
        assert "--sourcetable" not in command

    def test_build_command_with_directory(self, command_builder):
        """Test building command with directory output."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "parquet",
                "directory": "/tmp/output/",
            },
        )

        command = command_builder.build_command(request)
        assert "--directory" in command
        idx = command.index("--directory")
        assert command[idx + 1] == "/tmp/output/"

    def test_build_command_cloud_directory(self, command_builder):
        """Cloud output is conveyed by a cloud directory URL plus --cloudprofile."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "parquet",
                "directory": "s3://my-bucket/exports/",
            },
            options={
                "cloud_profile": "my-aws-profile",
            },
        )

        command = command_builder.build_command(request)
        # FastBCP has no --storagetarget flag: the cloud target is conveyed by
        # the cloud --directory path plus --cloudprofile.
        assert "--storagetarget" not in command
        assert "--directory" in command
        assert "s3://my-bucket/exports/" in command
        assert "--cloudprofile" in command
        assert "my-aws-profile" in command

    def test_build_command_parquet_compression(self, command_builder):
        """Test building command with parquet compression."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "parquet",
                "file_output": "/tmp/output.parquet",
                "parquet_compression": "Snappy",
            },
        )

        command = command_builder.build_command(request)
        assert "--parquetcompression" in command
        idx = command.index("--parquetcompression")
        assert command[idx + 1] == "Snappy"

    def test_build_command_with_delimiter_and_quotes(self, command_builder):
        """Test building command with delimiter and quotes."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
                "delimiter": "|",
                "quotes": '"',
                "encoding": "utf-8",
            },
        )

        command = command_builder.build_command(request)
        assert "--delimiter" in command
        assert "|" in command
        assert "--quotes" in command
        assert '"' in command
        assert "--encoding" in command
        assert "utf-8" in command

    def test_build_command_no_header(self, command_builder):
        """Test building command with no_header flag."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
                "no_header": True,
            },
        )

        command = command_builder.build_command(request)
        assert "--noheader" in command

    def test_build_command_timestamped_and_merge(self, command_builder):
        """Test building command with timestamped and merge flags."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
                "timestamped": True,
                "merge": True,
            },
        )

        command = command_builder.build_command(request)
        assert "--timestamped" in command
        assert command[command.index("--merge") + 1] == "true"

    def test_build_command_decimal_separator(self, command_builder):
        """Test building command with decimal separator."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
                "decimal_separator": ",",
            },
        )

        command = command_builder.build_command(request)
        assert "--decimalseparator" in command
        assert "," in command

    def test_build_command_bool_format(self, command_builder):
        """Test building command with bool format."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
                "bool_format": "1/0",
            },
        )

        command = command_builder.build_command(request)
        assert "--boolformat" in command
        assert "1/0" in command

    def test_build_command_date_format(self, command_builder):
        """Test building command with date format."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
                "date_format": "yyyy-MM-dd",
            },
        )

        command = command_builder.build_command(request)
        assert "--dateformat" in command
        assert "yyyy-MM-dd" in command

    def test_build_command_with_connect_string(self, command_builder):
        """Test building command with source connect_string."""
        request = ExportRequest(
            source={
                "type": "odbc",
                "database": "sourcedb",
                "table": "users",
                "connect_string": "Driver={ODBC Driver 17};Server=myhost;Database=sourcedb;UID=u;PWD=p",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )

        command = command_builder.build_command(request)
        assert "--sourceconnectstring" in command
        assert "--sourceserver" not in command
        assert "--sourceuser" not in command

    def test_build_command_with_dsn(self, command_builder):
        """Test building command with source DSN."""
        request = ExportRequest(
            source={
                "type": "odbc",
                "database": "sourcedb",
                "table": "users",
                "dsn": "MyDSN",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )

        command = command_builder.build_command(request)
        assert "--sourcedsn" in command
        idx = command.index("--sourcedsn")
        assert command[idx + 1] == "MyDSN"

    def test_build_command_with_trusted_auth(self, command_builder):
        """Test building command with trusted authentication."""
        request = ExportRequest(
            source={
                "type": "mssql",
                "server": "localhost",
                "database": "sourcedb",
                "table": "users",
                "trusted_auth": True,
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )

        command = command_builder.build_command(request)
        assert "--sourcetrusted" in command
        assert "--sourcepassword" not in command

    def test_build_command_with_provider(self, command_builder):
        """Test building command with source provider."""
        request = ExportRequest(
            source={
                "type": "oledb",
                "server": "localhost",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
                "provider": "SQLOLEDB",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )

        command = command_builder.build_command(request)
        assert "--sourceprovider" in command
        idx = command.index("--sourceprovider")
        assert command[idx + 1] == "SQLOLEDB"

    def test_build_command_with_application_intent(self, command_builder):
        """Test building command with application intent."""
        request = ExportRequest(
            source={
                "type": "mssql",
                "server": "localhost",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
                "application_intent": "ReadOnly",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
        )

        command = command_builder.build_command(request)
        assert "--applicationintent" in command
        assert "ReadOnly" in command

    def test_build_command_with_all_options(self, command_builder):
        """Test building command with all option parameters."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
            options={
                "method": "RangeId",
                "distribute_key_column": "id",
                "degree": 8,
                "run_id": "test-run-001",
                "settings_file": "/path/to/settings.json",
                "log_level": "Debug",
                "no_banner": True,
                "license_path": "/path/to/license.lic",
            },
        )

        command = command_builder.build_command(request)

        assert "--distributekeycolumn" in command
        assert "id" in command
        # FastBCP has no --batchsize or --mapmethod flags (those are FastTransfer).
        assert "--batchsize" not in command
        assert "--mapmethod" not in command
        assert "--runid" in command
        assert "test-run-001" in command
        assert "--settingsfile" in command
        assert "/path/to/settings.json" in command
        assert "--loglevel" in command
        assert "Debug" in command
        assert "--nobanner" in command
        assert "--license" in command
        assert "/path/to/license.lic" in command

    def test_build_command_with_data_driven_query(self, command_builder):
        """Test building command with data_driven_query."""
        request = ExportRequest(
            source={
                "type": "pgsql",
                "server": "localhost:5432",
                "database": "sourcedb",
                "table": "users",
                "user": "user",
                "password": "pass",
            },
            output={
                "format": "csv",
                "file_output": "/tmp/output.csv",
            },
            options={
                "method": "DataDriven",
                "distribute_key_column": "region",
                "data_driven_query": "SELECT DISTINCT region FROM users",
            },
        )

        command = command_builder.build_command(request)
        assert "--datadrivenquery" in command
        idx = command.index("--datadrivenquery")
        assert command[idx + 1] == "SELECT DISTINCT region FROM users"

    def test_mask_password(self, command_builder):
        """Test password masking in commands."""
        command = [
            "/path/to/FastBCP",
            "--sourceuser",
            "user1",
            "--sourcepassword",
            "secret123",
        ]

        masked = command_builder.mask_password(command)

        assert "secret123" not in masked
        assert masked.count("******") == 1
        assert "user1" in masked

    def test_mask_connection_string(self, command_builder):
        """Test connection string masking."""
        command = [
            "/path/to/FastBCP",
            "--sourceconnectstring",
            "Server=host;UID=user;PWD=secret",
        ]

        masked = command_builder.mask_password(command)
        assert "Server=host;UID=user;PWD=secret" not in masked
        assert masked.count("******") == 1

    def test_mask_short_flags(self, command_builder):
        """Test masking with short flags."""
        command = [
            "/path/to/FastBCP",
            "-x",
            "source_pass",
            "-g",
            "source_connstr",
        ]

        masked = command_builder.mask_password(command)
        assert "source_pass" not in masked
        assert "source_connstr" not in masked
        assert masked.count("******") == 2

    def test_format_command_display_with_mask(self, command_builder, sample_request):
        """Test formatting command for display with masked passwords."""
        command = command_builder.build_command(sample_request)
        display = command_builder.format_command_display(command, mask=True)

        assert "--sourcepassword ******" in display
        assert " sourcepass " not in display and not display.endswith(" sourcepass")
        assert "sourceuser" in display

    def test_format_command_display_without_mask(self, command_builder, sample_request):
        """Test formatting command for display without masking."""
        command = command_builder.build_command(sample_request)
        display = command_builder.format_command_display(command, mask=False)

        assert "--sourcepassword sourcepass" in display

    def test_get_version_method(self, command_builder):
        """Test get_version returns structured info."""
        info = command_builder.get_version()

        assert "preview_only" in info
        assert info["preview_only"] is False
        assert "version" in info
        assert "detected" in info
        assert "binary_path" in info
        assert "capabilities" in info
        assert "source_types" in info["capabilities"]
        assert "output_formats" in info["capabilities"]
        assert "parallelism_methods" in info["capabilities"]
        assert "storage_targets" in info["capabilities"]
        assert "supports_nobanner" in info["capabilities"]
        assert "supports_cloud_profile" in info["capabilities"]
        assert "supports_merge" in info["capabilities"]

    def test_version_detector_property(self, command_builder):
        """Test version_detector property is accessible."""
        assert command_builder.version_detector is not None

    @patch("subprocess.run")
    def test_execute_command_success(self, mock_run, command_builder):
        """Test successful command execution."""
        mock_result = Mock()
        mock_result.returncode = 0
        mock_result.stdout = "Export completed successfully"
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
        log_files = list(log_dir.glob("fastbcp_*.log"))
        assert len(log_files) == 1

        log_content = log_files[0].read_text()
        assert "FastBCP Execution Log" in log_content
        assert "Return Code: 0" in log_content


class TestHelperFunctions:
    """Tests for helper functions."""

    def test_get_supported_formats(self):
        """Test getting supported formats."""
        formats = get_supported_formats()

        assert isinstance(formats, dict)
        assert "Database Sources" in formats
        assert "Output Formats" in formats
        assert "Storage Targets" in formats

        # Check database sources
        sources = formats["Database Sources"]
        assert "PostgreSQL (pgsql, pgcopy)" in sources
        assert "SQL Server (mssql, msoledbsql, odbc, oledb)" in sources
        assert "Oracle (oraodp)" in sources
        assert "SAP HANA (hana)" in sources
        assert "Teradata (teradata)" in sources

        # Check output formats
        assert "csv" in formats["Output Formats"]
        assert "parquet" in formats["Output Formats"]
        assert "binary" in formats["Output Formats"]
        assert len(formats["Output Formats"]) == 7

        # Check storage targets
        assert "local" in formats["Storage Targets"]
        assert "s3" in formats["Storage Targets"]
        assert "azure_blob" in formats["Storage Targets"]
        assert len(formats["Storage Targets"]) == 7

    def test_suggest_parallelism_small_table(self):
        """Test parallelism suggestion for small table."""
        suggestion = suggest_parallelism_method(
            source_type="pgsql",
            has_numeric_key=True,
            has_identity_column=False,
            table_size_estimate="small",
        )

        assert suggestion["method"] == "None"
        assert "small" in suggestion["explanation"].lower()

    def test_suggest_parallelism_postgresql(self):
        """Test parallelism suggestion for PostgreSQL source."""
        suggestion = suggest_parallelism_method(
            source_type="pgsql",
            has_numeric_key=False,
            has_identity_column=False,
            table_size_estimate="large",
        )

        assert suggestion["method"] == "Physical"
        assert "Ctid" in suggestion["explanation"]

    def test_suggest_parallelism_oraodp(self):
        """Test parallelism suggestion for oraodp source."""
        suggestion = suggest_parallelism_method(
            source_type="oraodp",
            has_numeric_key=False,
            has_identity_column=False,
            table_size_estimate="medium",
        )

        assert suggestion["method"] == "Physical"
        assert "Rowid" in suggestion["explanation"]

    def test_suggest_parallelism_netezza(self):
        """Test parallelism suggestion for Netezza source types."""
        for nz_type in ["nzcopy", "nzoledb", "nzsql"]:
            suggestion = suggest_parallelism_method(
                source_type=nz_type,
                has_numeric_key=False,
                has_identity_column=False,
                table_size_estimate="large",
            )
            assert suggestion["method"] == "Physical"

    def test_suggest_parallelism_mssql_no_key(self):
        """Test parallelism suggestion for SQL Server without numeric key."""
        suggestion = suggest_parallelism_method(
            source_type="mssql",
            has_numeric_key=False,
            has_identity_column=False,
            table_size_estimate="large",
        )

        assert suggestion["method"] == "Physical"
        assert "Physloc" in suggestion["explanation"]

    def test_suggest_parallelism_msoledbsql_no_key(self):
        """Test parallelism suggestion for msoledbsql without numeric key."""
        suggestion = suggest_parallelism_method(
            source_type="msoledbsql",
            has_numeric_key=False,
            has_identity_column=False,
            table_size_estimate="medium",
        )

        assert suggestion["method"] == "Physical"
        assert "Physloc" in suggestion["explanation"]

    def test_suggest_parallelism_with_numeric_key(self):
        """Test parallelism suggestion for table with numeric key."""
        suggestion = suggest_parallelism_method(
            source_type="mssql",
            has_numeric_key=True,
            has_identity_column=True,
            table_size_estimate="large",
        )

        assert suggestion["method"] in ["RangeId", "Ntile"]

    def test_suggest_parallelism_generic_large_table(self):
        """Test parallelism suggestion for generic large table."""
        suggestion = suggest_parallelism_method(
            source_type="mysql",
            has_numeric_key=False,
            has_identity_column=False,
            table_size_estimate="large",
        )

        assert suggestion["method"] in ["DataDriven", "Ntile"]


class TestAdbcCommands:
    """ADBC connection types are passed through as-is to the CLI."""

    def test_adbc_type_emitted(self, command_builder):
        request = ExportRequest(
            source={
                "type": "adbc_oracle",
                "server": "dbhost:1521/ORCL",
                "database": "ORCL",
                "schema": "SALES",
                "table": "ORDERS",
                "user": "u",
                "password": "p",
            },
            output={"format": "parquet", "directory": "/tmp/out"},
        )
        command = command_builder.build_command(request)
        i = command.index("--sourceconnectiontype")
        assert command[i + 1] == "adbc_oracle"
        assert command[command.index("--fileoutput") + 1].endswith(".parquet")

    def test_adbc_formats_listed(self):
        formats = get_supported_formats()
        adbc = [k for k in formats["Database Sources"] if k.startswith("ADBC")]
        assert len(adbc) == 1
        assert formats["Database Sources"][adbc[0]] == ["parquet"]

    @pytest.mark.parametrize(
        "source_type,method",
        [
            ("adbc_pgsql", "Ctid"),
            ("adbc_oracle", "Rowid"),
            ("adbc_mssql", "Physloc"),
            ("adbc_netezza", "NZDataSlice"),
        ],
    )
    def test_parallelism_follows_native_type(self, source_type, method):
        result = suggest_parallelism_method(source_type, False, False, "large")
        assert result["method"] == "Physical"
        assert method in result["explanation"]

    @pytest.mark.parametrize(
        "source_type,method",
        [("pgsql", "Ctid"), ("oraodp", "Rowid"), ("mssql", "Physloc"), ("nzsql", "NZDataSlice")],
    )
    def test_engine_method_before_1_4(self, source_type, method):
        """Binaries older than 1.4 have no Physical: suggest the engine name."""
        result = suggest_parallelism_method(
            source_type, False, False, "large", physical_supported=False
        )
        assert result["method"] == method

    def test_teradata_no_physical(self):
        result = suggest_parallelism_method("adbc_teradata", False, False, "large")
        assert result["method"] != "Physical"


def test_dbpartition_command_has_no_key_column(command_builder):
    """DBPartition emits --parallelmethod DBPartition and no --distributekeycolumn."""
    request = ExportRequest(
        source={
            "type": "mssql",
            "server": "localhost",
            "database": "sales",
            "schema": "dbo",
            "table": "orders",
            "user": "u",
            "password": "p",
        },
        output={"format": "parquet", "directory": "/tmp/out"},
        options={"method": "DBPartition", "degree": 8},
    )
    command = command_builder.build_command(request)
    assert command[command.index("--parallelmethod") + 1] == "DBPartition"
    assert "--distributekeycolumn" not in command


def test_physical_command_has_no_key_column(command_builder):
    """Physical emits --parallelmethod Physical and no --distributekeycolumn."""
    request = ExportRequest(
        source={
            "type": "adbc_pgsql",
            "server": "localhost:5432",
            "database": "tpch",
            "schema": "tpch_10",
            "table": "orders",
            "user": "u",
            "password": "p",
        },
        output={"format": "parquet", "directory": "/tmp/out"},
        options={"method": "Physical", "degree": 8},
    )
    command = command_builder.build_command(request)
    assert command[command.index("--parallelmethod") + 1] == "Physical"
    assert "--distributekeycolumn" not in command


def _flag(command, flag):
    return command[command.index(flag) + 1]


class TestFastBCP17Commands:
    """adbc_db2 (1.7), backup_mssql (1.5) and backup_rman (1.6) commands."""

    def test_adbc_db2_command(self, command_builder):
        request = ExportRequest(
            source={"type": "adbc_db2", "server": "db2-host:50000", "database": "SAMPLE",
                    "schema": "DB2INST1", "table": "ORDERS", "user": "db2inst1", "password": "pw"},
            output={"format": "parquet", "directory": "/data/export"},
            options={"method": "DBPartition", "degree": 4},
        )
        command = command_builder.build_command(request)
        assert _flag(command, "--sourceconnectiontype") == "adbc_db2"
        assert _flag(command, "--sourceserver") == "db2-host:50000"
        assert _flag(command, "--sourcedatabase") == "SAMPLE"
        assert _flag(command, "--parallelmethod") == "DBPartition"
        assert "--sourcetrusted" not in command

    def test_backup_mssql_encrypted_command(self, command_builder):
        request = ExportRequest(
            source={"type": "backup_mssql", "server": "/var/opt/mssql/backup",
                    "database": "sales_encrypted.bak", "user": "/secure/keys/MyCert.pvk",
                    "password": "KeyPassword", "schema": "dbo", "table": "orders",
                    "connect_string": "adbc.arpemsbackup.geospatial=native"},
            output={"format": "parquet", "directory": "/export/orders"},
            options={"method": "Physical", "degree": 8},
        )
        command = command_builder.build_command(request)
        assert _flag(command, "--sourceconnectiontype") == "backup_mssql"
        assert _flag(command, "--sourceserver") == "/var/opt/mssql/backup"
        assert _flag(command, "--sourcedatabase") == "sales_encrypted.bak"
        assert _flag(command, "--sourceuser") == "/secure/keys/MyCert.pvk"
        assert _flag(command, "--sourcepassword") == "KeyPassword"
        assert _flag(command, "--sourceconnectstring") == "adbc.arpemsbackup.geospatial=native"
        assert _flag(command, "--parallelmethod") == "Physical"
        assert "--distributekeycolumn" not in command
        display = command_builder.format_command_display(command, mask=True)
        assert "KeyPassword" not in display

    def test_backup_rman_command(self, command_builder):
        request = ExportRequest(
            source={"type": "backup_rman", "server": "/backup/rman/orcl", "database": "l0/*;l1/**",
                    "schema": "SALES", "table": "ORDERS"},
            output={"format": "parquet", "directory": "/export/orders"},
            options={"method": "Physical", "degree": 8},
        )
        command = command_builder.build_command(request)
        assert _flag(command, "--sourceconnectiontype") == "backup_rman"
        assert _flag(command, "--sourcedatabase") == "l0/*;l1/**"
        assert "--sourceuser" not in command and "--sourcepassword" not in command

    def test_canonical_spelling_emitted(self, command_builder):
        request = ExportRequest(
            source={"type": "PGSQL", "server": "h:5432", "database": "d", "schema": "public",
                    "table": "t", "user": "u", "password": "p"},
            output={"format": "PARQUET", "directory": "/o", "parquet_compression": "zstd"},
            options={"method": "physical", "degree": 2, "log_level": "debug"},
        )
        command = command_builder.build_command(request)
        assert _flag(command, "--sourceconnectiontype") == "pgsql"
        assert _flag(command, "--parallelmethod") == "Physical"
        assert _flag(command, "--parquetcompression") == "Zstd"
        assert _flag(command, "--loglevel") == "Debug"
        assert _flag(command, "--fileoutput") == "output.parquet"

    def test_formats_list_backups_and_db2(self):
        sources = get_supported_formats()["Database Sources"]
        adbc = next(k for k in sources if k.startswith("ADBC"))
        assert "adbc_db2 1.7+" in adbc
        backups = [k for k in sources if "backup_" in k]
        assert len(backups) == 2
        assert all(sources[k] == ["parquet"] for k in backups)
        assert not any("hanaexport" in k for k in sources)

    @pytest.mark.parametrize("source_type", ["backup_mssql", "backup_rman"])
    @pytest.mark.parametrize("has_key", [True, False])
    def test_backup_suggestion_is_physical(self, source_type, has_key):
        result = suggest_parallelism_method(source_type, has_key, has_key, "large")
        assert result["method"] == "Physical"
        assert "Pages" in result["explanation"]

    def test_backup_small_table_suggestion_is_none(self):
        assert suggest_parallelism_method("backup_mssql", False, False, "small")["method"] == "None"

    def test_db2_suggestion_not_physical(self):
        assert suggest_parallelism_method("adbc_db2", False, False, "large")["method"] != "Physical"
        assert suggest_parallelism_method("adbc_db2", True, True, "large")["method"] == "RangeId"

    def test_version_capabilities_report_new_flags(self, command_builder):
        from src.fastbcp.version import VERSION_REGISTRY
        caps = command_builder._get_version_capabilities(VERSION_REGISTRY["1.7.0.0"])
        assert "adbc_db2" in caps["source_types"] and "backup_rman" in caps["source_types"]
        assert caps["supports_backup_encryption"] is True
        assert caps["supports_backup_rman_paths"] is True
