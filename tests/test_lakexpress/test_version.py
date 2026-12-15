"""Tests for version detection and capabilities registry."""

import subprocess
from unittest.mock import patch, Mock

import pytest

from src.lakexpress.version import (
    VERSION_REGISTRY,
    VersionCapabilities,
    check_version_compatibility,
)
from src.base.version_detector import BaseVersionDetector as VersionDetector, ToolVersion


class TestToolVersion:
    """Tests for ToolVersion dataclass."""

    def test_parse_full_version_string(self):
        """Test parsing a full 'LakeXpress X.Y.Z' string."""
        v = ToolVersion.parse("LakeXpress 0.2.8")
        assert v.parts[0] == 0
        assert v.parts[1] == 2
        assert v.parts[2] == 8

    def test_parse_numeric_only(self):
        """Test parsing a bare version number."""
        v = ToolVersion.parse("0.2.8")
        assert v == ToolVersion(parts=(0, 2, 8))

    def test_parse_with_whitespace(self):
        """Test parsing a version string with leading/trailing whitespace."""
        v = ToolVersion.parse("  LakeXpress 1.2.3  ")
        assert v == ToolVersion(parts=(1, 2, 3))

    def test_parse_invalid_string(self):
        """Test that an unparseable string raises ValueError."""
        with pytest.raises(ValueError, match="Cannot parse version"):
            ToolVersion.parse("no version here")

    def test_parse_incomplete_version(self):
        """Test that a string with no version number raises ValueError."""
        with pytest.raises(ValueError, match="Cannot parse version"):
            ToolVersion.parse("no_digits_here")

    def test_str_representation(self):
        """Test string representation."""
        v = ToolVersion(parts=(0, 2, 8))
        assert str(v) == "0.2.8"

    def test_equality(self):
        """Test equality comparison."""
        a = ToolVersion(parts=(0, 2, 8))
        b = ToolVersion(parts=(0, 2, 8))
        assert a == b

    def test_inequality(self):
        """Test inequality comparison."""
        a = ToolVersion(parts=(0, 2, 8))
        b = ToolVersion(parts=(0, 3, 0))
        assert a != b

    def test_less_than(self):
        """Test less-than comparison."""
        a = ToolVersion(parts=(0, 2, 7))
        b = ToolVersion(parts=(0, 2, 8))
        assert a < b

    def test_greater_than(self):
        """Test greater-than comparison (via total_ordering)."""
        a = ToolVersion(parts=(0, 2, 8))
        b = ToolVersion(parts=(0, 2, 7))
        assert a > b

    def test_comparison_across_fields(self):
        """Test comparison across major/minor/patch."""
        versions = [
            ToolVersion(parts=(0, 1, 0)),
            ToolVersion(parts=(0, 2, 0)),
            ToolVersion(parts=(0, 2, 8)),
            ToolVersion(parts=(0, 3, 0)),
            ToolVersion(parts=(1, 0, 0)),
        ]
        for i in range(len(versions) - 1):
            assert versions[i] < versions[i + 1]


class TestVersionDetector:
    """Tests for VersionDetector class."""

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_success(self, mock_run):
        """Test successful version detection."""
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.2.8\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        version = detector.detect()

        assert version == ToolVersion(parts=(0, 2, 8))
        mock_run.assert_called_once_with(
            ["/fake/binary", "--version", "--nobanner"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_failure_no_match(self, mock_run):
        """Test detection when output doesn't match version pattern."""
        mock_result = Mock()
        mock_result.stdout = "Unknown output"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        version = detector.detect()

        assert version is None

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_timeout(self, mock_run):
        """Test detection handles timeout gracefully."""
        mock_run.side_effect = subprocess.TimeoutExpired(cmd="test", timeout=10)

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        version = detector.detect()

        assert version is None

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_binary_not_found(self, mock_run):
        """Test detection handles missing binary gracefully."""
        mock_run.side_effect = FileNotFoundError("No such file")

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        version = detector.detect()

        assert version is None

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_caching(self, mock_run):
        """Test that second call returns cached result without re-running subprocess."""
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.2.8\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        v1 = detector.detect()
        v2 = detector.detect()

        assert v1 == v2
        assert mock_run.call_count == 1

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_known_version(self, mock_run):
        """Test capabilities resolution for a known version."""
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.2.8\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        detector.detect()
        caps = detector.capabilities

        assert "postgresql" in caps.source_databases
        assert "sqlite" in caps.log_databases
        assert "s3" in caps.storage_backends
        assert "snowflake" in caps.publish_targets
        assert "Zstd" in caps.compression_types
        assert caps.supports_no_banner is True
        assert caps.supports_version_flag is True
        assert caps.supports_incremental is True
        assert caps.supports_cleanup is True

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_newer_unknown_version(self, mock_run):
        """Test capabilities falls back to latest known for newer unknown version."""
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 1.0.0\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        detector.detect()
        caps = detector.capabilities

        # Should get the latest known capabilities
        assert caps == VERSION_REGISTRY["0.6.16"]

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_undetected_version(self, mock_run):
        """Test capabilities falls back to latest known when detection fails."""
        mock_run.side_effect = FileNotFoundError("No such file")

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        detector.detect()
        caps = detector.capabilities

        # Should fall back to latest known
        assert caps == VERSION_REGISTRY["0.6.16"]

    def test_registry_028_source_completeness(self):
        """Test that 0.2.8 registry has all expected source databases."""
        caps = VERSION_REGISTRY["0.2.8"]
        expected = {
            "sqlserver",
            "postgresql",
            "oracle",
            "mysql",
            "mariadb",
        }
        assert caps.source_databases == expected

    def test_registry_028_log_completeness(self):
        """Test that 0.2.8 registry has all expected log databases."""
        caps = VERSION_REGISTRY["0.2.8"]
        expected = {
            "sqlserver",
            "postgresql",
            "mysql",
            "mariadb",
            "sqlite",
            "duckdb",
        }
        assert caps.log_databases == expected

    def test_registry_028_storage_completeness(self):
        """Test that 0.2.8 registry has all expected storage backends."""
        caps = VERSION_REGISTRY["0.2.8"]
        expected = {
            "local",
            "s3",
            "s3compatible",
            "gcs",
            "azure_adls",
            "onelake",
        }
        assert caps.storage_backends == expected

    def test_registry_028_publish_completeness(self):
        """Test that 0.2.8 registry has all expected publish targets."""
        caps = VERSION_REGISTRY["0.2.8"]
        expected = {
            "snowflake",
            "databricks",
            "fabric",
            "bigquery",
            "motherduck",
            "glue",
            "ducklake",
        }
        assert caps.publish_targets == expected

    def test_registry_028_compression_completeness(self):
        """Test that 0.2.8 registry has all expected compression types."""
        caps = VERSION_REGISTRY["0.2.8"]
        expected = {"Zstd", "Snappy", "Gzip", "Lz4", "None"}
        assert caps.compression_types == expected

    def test_registry_028_command_completeness(self):
        """Test that 0.2.8 registry has all 14 commands."""
        caps = VERSION_REGISTRY["0.2.8"]
        assert len(caps.commands) == 14
        expected = {
            "logdb_init",
            "logdb_drop",
            "logdb_truncate",
            "logdb_locks",
            "logdb_release_locks",
            "config_create",
            "config_delete",
            "config_list",
            "sync",
            "sync_export",
            "sync_publish",
            "run",
            "status",
            "cleanup",
        }
        assert caps.commands == expected

    def test_registry_029_exists(self):
        """Test that 0.2.9 registry entry exists and includes saphana."""
        assert "0.2.9" in VERSION_REGISTRY
        caps = VERSION_REGISTRY["0.2.9"]
        assert "saphana" in caps.source_databases

    def test_registry_029_source_completeness(self):
        """Test that 0.2.9 has all expected source databases including saphana."""
        caps = VERSION_REGISTRY["0.2.9"]
        expected = {
            "sqlserver",
            "postgresql",
            "oracle",
            "mysql",
            "mariadb",
            "saphana",
        }
        assert caps.source_databases == expected

    def test_supports_quiet_fbcp_029(self):
        """Test that supports_quiet_fbcp is True in 0.2.9."""
        caps = VERSION_REGISTRY["0.2.9"]
        assert caps.supports_quiet_fbcp is True

    def test_supports_quiet_fbcp_028(self):
        """Test that supports_quiet_fbcp is False in 0.2.8."""
        caps = VERSION_REGISTRY["0.2.8"]
        assert caps.supports_quiet_fbcp is False


class TestCheckVersionCompatibility:
    """Tests for check_version_compatibility function."""

    def test_quiet_fbcp_on_029_no_warning(self):
        """quiet_fbcp=True on 0.2.9 produces no warnings."""
        caps = VERSION_REGISTRY["0.2.9"]
        version = ToolVersion(parts=(0, 2, 9))
        warnings = check_version_compatibility(
            "sync", {"quiet_fbcp": True}, caps, version
        )
        assert warnings == []

    def test_quiet_fbcp_on_028_produces_warning(self):
        """quiet_fbcp=True on 0.2.8 produces a warning mentioning 0.2.9."""
        caps = VERSION_REGISTRY["0.2.8"]
        version = ToolVersion(parts=(0, 2, 8))
        warnings = check_version_compatibility(
            "sync", {"quiet_fbcp": True}, caps, version
        )
        assert len(warnings) == 1
        assert "0.2.9" in warnings[0]
        assert "quiet_fbcp" in warnings[0]

    def test_quiet_fbcp_on_irrelevant_command_no_warning(self):
        """quiet_fbcp=True on config_create (irrelevant) produces no warnings."""
        caps = VERSION_REGISTRY["0.2.8"]
        version = ToolVersion(parts=(0, 2, 8))
        warnings = check_version_compatibility(
            "config_create", {"quiet_fbcp": True}, caps, version
        )
        assert warnings == []

    def test_quiet_fbcp_false_on_028_no_warning(self):
        """quiet_fbcp=False on 0.2.8 produces no warnings."""
        caps = VERSION_REGISTRY["0.2.8"]
        version = ToolVersion(parts=(0, 2, 8))
        warnings = check_version_compatibility(
            "sync", {"quiet_fbcp": False}, caps, version
        )
        assert warnings == []

    def test_quiet_fbcp_sync_export_on_028_produces_warning(self):
        """quiet_fbcp=True for sync_export on 0.2.8 produces a warning."""
        caps = VERSION_REGISTRY["0.2.8"]
        version = ToolVersion(parts=(0, 2, 8))
        warnings = check_version_compatibility(
            "sync_export", {"quiet_fbcp": True}, caps, version
        )
        assert len(warnings) == 1
        assert "0.2.9" in warnings[0]

    def test_basic_params_no_warnings(self):
        """Basic params without version-gated features produce no warnings."""
        caps = VERSION_REGISTRY["0.2.8"]
        version = ToolVersion(parts=(0, 2, 8))
        warnings = check_version_compatibility(
            "sync", {"sync_id": "my_sync"}, caps, version
        )
        assert warnings == []

    def test_sync_on_040_missing_all_required_args_warns(self):
        """sync on 0.4.0 missing -a, --lxdb_auth_id, and --sync_id warns about all three."""
        caps = VERSION_REGISTRY["0.4.0"]
        version = ToolVersion(parts=(0, 4, 0))
        warnings = check_version_compatibility("sync", {}, caps, version)
        assert len(warnings) == 1
        msg = warnings[0]
        assert "--sync_id" in msg
        assert "--lxdb_auth_id" in msg
        assert "auth_file" in msg
        assert "0.4.0" in msg or "0, 4, 0" in msg

    def test_sync_on_043_all_required_args_provided_no_warning(self):
        """sync on 0.4.3 with all three required args produces no sync-registry warning."""
        caps = VERSION_REGISTRY["0.4.3"]
        version = ToolVersion(parts=(0, 4, 3))
        warnings = check_version_compatibility(
            "sync",
            {
                "sync_id": "my_sync",
                "log_db_auth_id": "tracking_db",
                "auth_file": "/tmp/auth.json",
            },
            caps,
            version,
        )
        assert warnings == []

    def test_sync_on_030_missing_args_no_warning(self):
        """sync on 0.3.0 (pre-removal) does NOT warn about missing sync registry args."""
        caps = VERSION_REGISTRY["0.3.0"]
        version = ToolVersion(parts=(0, 3, 0))
        warnings = check_version_compatibility("sync", {}, caps, version)
        # 0.3.0 still had the local sync registry, so all three are optional.
        assert warnings == []

    def test_sync_export_on_042_missing_lxdb_auth_id_warns(self):
        """sync_export on 0.4.2 missing only --lxdb_auth_id warns and names the missing flag."""
        caps = VERSION_REGISTRY["0.4.2"]
        version = ToolVersion(parts=(0, 4, 2))
        warnings = check_version_compatibility(
            "sync_export",
            {"sync_id": "my_sync", "auth_file": "/tmp/auth.json"},
            caps,
            version,
        )
        assert len(warnings) == 1
        assert "--lxdb_auth_id" in warnings[0]
        assert "--sync_id" not in warnings[0]
        assert "auth_file" not in warnings[0]


class TestRegistry045To0410:
    """Registry entries for LakeXpress 0.4.5 - 0.4.10 (0.4.6 was never tagged)."""

    RELEASED = ["0.4.5", "0.4.7", "0.4.8", "0.4.9", "0.4.10"]

    @pytest.mark.parametrize("version", RELEASED)
    def test_released_versions_registered(self, version):
        """Every released 0.4.5+ version has a registry entry."""
        assert version in VERSION_REGISTRY

    def test_046_not_registered(self):
        """0.4.6 was rolled into 0.4.7 and never released."""
        assert "0.4.6" not in VERSION_REGISTRY

    @pytest.mark.parametrize("version", RELEASED)
    def test_no_cli_surface_change_vs_044(self, version):
        """0.4.5 - 0.4.10 add no CLI surface: capabilities match 0.4.4."""
        assert VERSION_REGISTRY[version] == VERSION_REGISTRY["0.4.4"]
        assert VERSION_REGISTRY[version].supports_sync_registry is False

    @patch("src.base.version_detector.subprocess.run")
    def test_0410_resolves_to_its_own_entry(self, mock_run):
        """0.4.10 sorts numerically after 0.4.9 and resolves to its own entry."""
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.4.10 (build 2026-09-24T12:00:00Z)\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        assert detector.detect() == ToolVersion(parts=(0, 4, 10))
        assert detector.capabilities is VERSION_REGISTRY["0.4.10"]

    @pytest.mark.parametrize(
        "output,expected",
        [
            # 0.4.9+ appends the build date to --version
            ("LakeXpress 0.4.9 (build 2026-09-24T10:00:00Z)\n", (0, 4, 9)),
            # 0.4.9 binaries mis-reported a setuptools_scm dev version
            ("LakeXpress 0.4.9.post1.dev0+gabc1234.d20260924\n", (0, 4, 9)),
        ],
    )
    @patch("src.base.version_detector.subprocess.run")
    def test_detect_new_version_output_formats(self, mock_run, output, expected):
        """The detector regex handles the 0.4.9+ --version output formats."""
        mock_result = Mock()
        mock_result.stdout = output
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        assert detector.detect() == ToolVersion(parts=expected)


class TestRegistry050To065:
    """Registry entries for LakeXpress 0.5.0 - 0.6.5."""

    RELEASED = ["0.5.0", "0.6.0", "0.6.1", "0.6.2", "0.6.3", "0.6.4", "0.6.5"]

    @pytest.mark.parametrize("version", RELEASED)
    def test_released_versions_registered(self, version):
        assert version in VERSION_REGISTRY

    @pytest.mark.parametrize("version", RELEASED)
    def test_same_databases_targets_and_commands_as_0410(self, version):
        """No source, storage, target or command was added after 0.4.10."""
        caps, base = VERSION_REGISTRY[version], VERSION_REGISTRY["0.4.10"]
        for field in (
            "source_databases",
            "log_databases",
            "storage_backends",
            "publish_targets",
            "compression_types",
            "commands",
        ):
            assert getattr(caps, field) == getattr(base, field)
        assert caps.supports_sync_registry is False

    def test_050_matches_0410(self):
        assert VERSION_REGISTRY["0.5.0"] == VERSION_REGISTRY["0.4.10"]

    @pytest.mark.parametrize(
        "version,expected",
        [("0.4.10", False), ("0.5.0", False), ("0.6.0", True), ("0.6.5", True)],
    )
    def test_license_required_from_060(self, version, expected):
        assert VERSION_REGISTRY[version].requires_license is expected

    @pytest.mark.parametrize(
        "version,expected",
        [("0.6.0", False), ("0.6.4", False), ("0.6.5", True)],
    )
    def test_unbounded_number_type_from_065(self, version, expected):
        assert VERSION_REGISTRY[version].supports_unbounded_number_type is expected

    @patch("src.base.version_detector.subprocess.run")
    def test_065_detected(self, mock_run):
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.6.5 (build 2026-11-16T12:00:00Z)\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        assert detector.detect() == ToolVersion(parts=(0, 6, 5))
        assert detector.capabilities is VERSION_REGISTRY["0.6.5"]

    def test_unbounded_number_type_warns_before_065(self):
        warnings = check_version_compatibility(
            "config_create",
            {"unbounded_number_type": "varchar"},
            VERSION_REGISTRY["0.6.4"],
            ToolVersion(parts=(0, 6, 4)),
        )
        assert len(warnings) == 1
        assert "--unbounded_number_type requires LakeXpress 0.6.5+" in warnings[0]
        assert "0.6.4" in warnings[0]

    def test_unbounded_number_type_no_warning_on_065(self):
        warnings = check_version_compatibility(
            "config_create",
            {"unbounded_number_type": "decimal_strict"},
            VERSION_REGISTRY["0.6.5"],
            ToolVersion(parts=(0, 6, 5)),
        )
        assert warnings == []


class TestRegistry066To0610:
    """Registry entries for LakeXpress 0.6.6 - 0.6.10 (no CLI surface change)."""

    RELEASED = ["0.6.6", "0.6.7", "0.6.8", "0.6.9", "0.6.10"]

    @pytest.mark.parametrize("version", RELEASED)
    def test_same_capabilities_as_065(self, version):
        assert VERSION_REGISTRY[version] == VERSION_REGISTRY["0.6.5"]
        assert VERSION_REGISTRY[version].requires_license is True
        assert VERSION_REGISTRY[version].supports_unbounded_number_type is True


class TestRegistry0611To0616:
    """Registry entries for LakeXpress 0.6.11 - 0.6.16 (there is no 0.6.13)."""

    def test_no_0613(self):
        assert "0.6.13" not in VERSION_REGISTRY

    @pytest.mark.parametrize("version", ["0.6.11", "0.6.12", "0.6.14"])
    def test_partitioned_exports_broken_0611_to_0614(self, version):
        assert VERSION_REGISTRY[version].partitioned_export_broken is True

    @pytest.mark.parametrize("version", ["0.6.10", "0.6.15", "0.6.16"])
    def test_partitioned_exports_work(self, version):
        assert VERSION_REGISTRY[version].partitioned_export_broken is False

    @pytest.mark.parametrize("version", ["0.6.11", "0.6.12"])
    def test_0611_0612_same_surface_as_0610(self, version):
        caps = VERSION_REGISTRY[version]
        assert caps.source_databases == VERSION_REGISTRY["0.6.10"].source_databases
        assert caps.compression_types == VERSION_REGISTRY["0.6.10"].compression_types

    @pytest.mark.parametrize("version", ["0.6.14", "0.6.15", "0.6.16"])
    def test_db2_and_netezza_from_0614(self, version):
        assert {"db2", "netezza"} <= VERSION_REGISTRY[version].source_databases
        assert "teradata" in VERSION_REGISTRY[version].source_databases

    def test_no_db2_netezza_before_0614(self):
        assert "db2" not in VERSION_REGISTRY["0.6.12"].source_databases
        assert "netezza" not in VERSION_REGISTRY["0.6.12"].source_databases

    def test_lz4raw_from_0616(self):
        assert "Lz4Raw" in VERSION_REGISTRY["0.6.16"].compression_types
        assert "Lz4" in VERSION_REGISTRY["0.6.16"].compression_types
        assert "Lz4Raw" not in VERSION_REGISTRY["0.6.15"].compression_types

    def test_0616_flags(self):
        caps = VERSION_REGISTRY["0.6.16"]
        assert caps.supports_auto_parallel_degree is True
        assert caps.sends_physical_method is True
        assert caps.supports_fastbcp_debug_log is True
        old = VERSION_REGISTRY["0.6.15"]
        assert old.supports_auto_parallel_degree is False
        assert old.sends_physical_method is False
        assert old.supports_fastbcp_debug_log is False

    @patch("src.base.version_detector.subprocess.run")
    def test_0616_is_latest_known(self, mock_run):
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.6.16 (build 2026-12-08T12:00:00Z)\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        assert detector.detect() == ToolVersion(parts=(0, 6, 16))
        assert detector._sorted_versions[-1][0] == ToolVersion(parts=(0, 6, 16))
        assert detector.capabilities is VERSION_REGISTRY["0.6.16"]

    @patch("src.base.version_detector.subprocess.run")
    def test_0613_resolves_to_0612(self, mock_run):
        """A 0.6.13 never shipped; a binary reporting it gets 0.6.12's capabilities."""
        mock_result = Mock()
        mock_result.stdout = "LakeXpress 0.6.13\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"LakeXpress\s+(\d+\.\d+\.\d+)",
            "LakeXpress",
        )
        detector.detect()
        assert detector.capabilities is VERSION_REGISTRY["0.6.12"]


class TestVersionWarnings0611To0616:
    """Version-compatibility warnings for the features of 0.6.14 - 0.6.16."""

    def _warn(self, command, params, version):
        parts = tuple(int(x) for x in version.split("."))
        return check_version_compatibility(
            command, params, VERSION_REGISTRY[version], ToolVersion(parts=parts)
        )

    def test_lz4raw_warns_before_0616(self):
        warnings = self._warn("config_create", {"compression_type": "Lz4Raw"}, "0.6.15")
        assert len(warnings) == 1
        assert "Lz4Raw requires LakeXpress 0.6.16+" in warnings[0]
        assert "0.6.15" in warnings[0]

    def test_lz4raw_no_warning_on_0616(self):
        assert self._warn("config_create", {"compression_type": "Lz4Raw"}, "0.6.16") == []

    def test_lz4_no_warning(self):
        assert self._warn("config_create", {"compression_type": "Lz4"}, "0.6.9") == []

    @pytest.mark.parametrize("degree", [0, -1, -2, -1023])
    def test_core_relative_degree_warns_before_0616(self, degree):
        warnings = self._warn("config_create", {"fastbcp_p": degree}, "0.6.15")
        assert len(warnings) == 1
        assert f"--fastbcp_p {degree}" in warnings[0]
        assert "0.6.16+" in warnings[0]
        assert "one stream" in warnings[0]

    @pytest.mark.parametrize("degree", [0, -2])
    def test_core_relative_degree_no_warning_on_0616(self, degree):
        assert self._warn("config_create", {"fastbcp_p": degree}, "0.6.16") == []

    @pytest.mark.parametrize("degree", [1, 2, 16, 1023])
    def test_positive_degree_no_warning(self, degree):
        assert self._warn("config_create", {"fastbcp_p": degree}, "0.6.9") == []

    @pytest.mark.parametrize("version", ["0.6.11", "0.6.12", "0.6.14"])
    @pytest.mark.parametrize(
        "config,names",
        [
            ("dbo.orders:Timepartition:o_orderdate:16", "Timepartition"),
            ("sales.orders:datadriven:region:4", "DataDriven"),
            (
                "a.t1:DataDriven:k:4;a.t2:Ntile:id:8;a.t3:TimePartition:d:2",
                "DataDriven and Timepartition",
            ),
        ],
    )
    def test_partitioned_methods_warn_0611_to_0614(self, version, config, names):
        warnings = self._warn(
            "config_create", {"fastbcp_table_config": config}, version
        )
        assert len(warnings) == 1
        assert f"fails the {names} exports" in warnings[0]
        assert "exit code 41" in warnings[0]
        assert "fixed in 0.6.15" in warnings[0]

    @pytest.mark.parametrize("version", ["0.6.10", "0.6.15", "0.6.16"])
    def test_partitioned_methods_no_warning_outside_range(self, version):
        params = {"fastbcp_table_config": "dbo.orders:Timepartition:o_orderdate:16"}
        assert self._warn("config_create", params, version) == []

    def test_other_methods_no_warning_on_0614(self):
        params = {"fastbcp_table_config": "dbo.orders:Ntile:o_orderkey:8;dbo.x:None::1"}
        assert self._warn("config_create", params, "0.6.14") == []

    @pytest.mark.parametrize("version", ["0.6.9", "0.6.12"])
    def test_physical_in_table_config_warns_before_0614(self, version):
        params = {"fastbcp_table_config": "public.orders:Physical::8"}
        warnings = self._warn("config_create", params, version)
        assert len(warnings) == 1
        assert "Physical in --fastbcp_table_config needs LakeXpress 0.6.14+" in warnings[0]
        assert "Physical (Ctid)" in warnings[0]

    @pytest.mark.parametrize("version", ["0.6.14", "0.6.16"])
    def test_physical_in_table_config_no_warning_from_0614(self, version):
        params = {"fastbcp_table_config": "public.orders:physical::8"}
        assert self._warn("config_create", params, version) == []
        assert VERSION_REGISTRY[version].supports_physical_in_table_config is True

    def test_engine_specific_names_no_warning_before_0614(self):
        params = {"fastbcp_table_config": "public.orders:Ctid::8;dbo.t:Physloc::4"}
        assert self._warn("config_create", params, "0.6.12") == []

    @pytest.mark.parametrize("source,label", [("db2", "Db2"), ("netezza", "Netezza")])
    def test_new_sources_warn_before_0614(self, source, label):
        warnings = self._warn("workflow", {"source_db_type": source}, "0.6.12")
        assert len(warnings) == 1
        assert label in warnings[0]
        assert "0.6.14+" in warnings[0]

    @pytest.mark.parametrize("source", ["db2", "netezza"])
    def test_new_sources_no_warning_from_0614(self, source):
        assert self._warn("workflow", {"source_db_type": source}, "0.6.14") == []


class TestLakeXpressDocVersions:
    """Doc search follows the versions the LakeXpress site publishes."""

    @pytest.mark.parametrize(
        "detected,expected",
        [("0.6.16", "0.6"), ("0.6.9", "0.6"), ("0.6.8", "0.6"), ("0.6.5", "0.6"), ("0.3.5", "0.3"), ("0.4.10", "0.6"), (None, "0.6")],
    )
    def test_best_doc_version(self, detected, expected):
        from src.doc_search.cache import best_version_for
        from src.doc_search.doc_versions import LAKEXPRESS_DOC_VERSIONS

        assert (
            best_version_for("lakexpress", detected, LAKEXPRESS_DOC_VERSIONS)
            == expected
        )

    def test_06_is_served_at_latest(self):
        from src.doc_search.doc_versions import DOC_URL_VERSION_ALIASES, DOC_URLS

        version = DOC_URL_VERSION_ALIASES["lakexpress"].get("0.6", "0.6")
        assert (
            DOC_URLS["lakexpress"].format(version=version)
            == "https://lakexpress-docs.arpe.io/latest/sitemap"
        )
        assert DOC_URL_VERSION_ALIASES["lakexpress"].get("0.3", "0.3") == "0.3"
