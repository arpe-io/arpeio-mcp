"""Tests for version detection and capabilities registry."""

import subprocess
from unittest.mock import patch, Mock

import pytest

from src.fastbcp.version import (
    VERSION_REGISTRY,
    VersionCapabilities,
    check_version_compatibility,
)
from src.base.version_detector import BaseVersionDetector as VersionDetector, ToolVersion


class TestToolVersion:
    """Tests for ToolVersion dataclass."""

    def test_parse_full_version_string(self):
        """Test parsing a full 'FastBCP Version X.Y.Z.W' string."""
        v = ToolVersion.parse("FastBCP Version 0.29.1.0")
        assert v.parts[0] == 0
        assert v.parts[1] == 29
        assert v.parts[2] == 1
        assert v.parts[3] == 0

    def test_parse_numeric_only(self):
        """Test parsing a bare version number."""
        v = ToolVersion.parse("0.29.1.0")
        assert v == ToolVersion(parts=(0, 29, 1, 0))

    def test_parse_with_whitespace(self):
        """Test parsing a version string with leading/trailing whitespace."""
        v = ToolVersion.parse("  FastBCP Version 1.2.3.4  ")
        assert v == ToolVersion(parts=(1, 2, 3, 4))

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
        v = ToolVersion(parts=(0, 29, 1, 0))
        assert str(v) == "0.29.1.0"

    def test_equality(self):
        """Test equality comparison."""
        a = ToolVersion(parts=(0, 29, 1, 0))
        b = ToolVersion(parts=(0, 29, 1, 0))
        assert a == b

    def test_inequality(self):
        """Test inequality comparison."""
        a = ToolVersion(parts=(0, 29, 1, 0))
        b = ToolVersion(parts=(0, 30, 0, 0))
        assert a != b

    def test_less_than(self):
        """Test less-than comparison."""
        a = ToolVersion(parts=(0, 28, 0, 0))
        b = ToolVersion(parts=(0, 29, 1, 0))
        assert a < b

    def test_greater_than(self):
        """Test greater-than comparison (via total_ordering)."""
        a = ToolVersion(parts=(0, 29, 1, 0))
        b = ToolVersion(parts=(0, 28, 9, 9))
        assert a > b

    def test_comparison_across_fields(self):
        """Test comparison across major/minor/patch/build."""
        versions = [
            ToolVersion(parts=(0, 28, 0, 0)),
            ToolVersion(parts=(0, 29, 0, 0)),
            ToolVersion(parts=(0, 29, 0, 1)),
            ToolVersion(parts=(0, 29, 1, 0)),
            ToolVersion(parts=(1, 0, 0, 0)),
        ]
        for i in range(len(versions) - 1):
            assert versions[i] < versions[i + 1]


class TestVersionDetector:
    """Tests for VersionDetector class."""

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_success(self, mock_run):
        """Test successful version detection."""
        mock_result = Mock()
        mock_result.stdout = "FastBCP Version 0.29.1.0\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        version = detector.detect()

        assert version == ToolVersion(parts=(0, 29, 1, 0))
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
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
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
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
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
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        version = detector.detect()

        assert version is None

    @patch("src.base.version_detector.subprocess.run")
    def test_detect_caching(self, mock_run):
        """Test that second call returns cached result without re-running subprocess."""
        mock_result = Mock()
        mock_result.stdout = "FastBCP Version 0.29.1.0\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        v1 = detector.detect()
        v2 = detector.detect()

        assert v1 == v2
        assert mock_run.call_count == 1

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_known_version(self, mock_run):
        """Test capabilities resolution for a known version."""
        mock_result = Mock()
        mock_result.stdout = "FastBCP Version 0.29.1.0\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        detector.detect()
        caps = detector.capabilities

        assert "oraodp" in caps.source_types
        assert "parquet" in caps.output_formats
        assert "s3" in caps.storage_targets
        assert caps.supports_nobanner is True
        assert caps.supports_version_flag is True
        assert caps.supports_cloud_profile is True
        assert caps.supports_merge is True

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_newer_unknown_version(self, mock_run):
        """Test capabilities falls back to latest known for newer unknown version."""
        mock_result = Mock()
        mock_result.stdout = "FastBCP Version 9.0.0.0\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        detector.detect()
        caps = detector.capabilities

        # Should get the latest known capabilities
        assert caps == VERSION_REGISTRY["1.7.5.0"]

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_patch_version_resolves_to_minor(self, mock_run):
        """A 1.1.x patch release resolves to the 1.1.0.0 entry (no adbc_oracle)."""
        mock_result = Mock()
        mock_result.stdout = "FastBCP Version 1.1.4.0\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        detector.detect()
        assert detector.capabilities == VERSION_REGISTRY["1.1.0.0"]
        assert "adbc_oracle" not in detector.capabilities.source_types

    @patch("src.base.version_detector.subprocess.run")
    def test_capabilities_undetected_version(self, mock_run):
        """Test capabilities falls back to latest known when detection fails."""
        mock_run.side_effect = FileNotFoundError("No such file")

        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        detector.detect()
        caps = detector.capabilities

        # Should fall back to latest known
        assert caps == VERSION_REGISTRY["1.7.5.0"]

    def test_registry_0291_source_completeness(self):
        """Test that 0.29.1.0 registry has all expected source types."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        expected = {
            "clickhouse",
            "hana",
            "mssql",
            "msoledbsql",
            "mysql",
            "nzcopy",
            "nzoledb",
            "nzsql",
            "odbc",
            "oledb",
            "oraodp",
            "pgcopy",
            "pgsql",
            "teradata",
        }
        assert caps.source_types == expected

    def test_registry_0291_format_completeness(self):
        """Test that 0.29.1.0 registry has all expected output formats."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        expected = {
            "csv",
            "tsv",
            "json",
            "bson",
            "parquet",
            "xlsx",
            "binary",
        }
        assert caps.output_formats == expected

    def test_registry_0291_method_completeness(self):
        """Test that 0.29.1.0 registry has all expected parallelism methods."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        expected = {
            "Ctid",
            "DataDriven",
            "Ntile",
            "NZDataSlice",
            "None",
            "Physloc",
            "Random",
            "RangeId",
            "Rowid",
        }
        assert caps.parallelism_methods == expected

    def test_registry_0310_matches_0300(self):
        """0.31.0.0 should have the same capability surface as 0.30.0.0 (internal-only change)."""
        assert VERSION_REGISTRY["0.31.0.0"] == VERSION_REGISTRY["0.30.0.0"]

    def test_registry_0291_storage_completeness(self):
        """Test that 0.29.1.0 registry has all expected storage targets."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        expected = {
            "local",
            "s3",
            "s3compatible",
            "azure_blob",
            "azure_datalake",
            "fabric_onelake",
        }
        assert caps.storage_targets == expected


class TestCheckVersionCompatibility:
    """Tests for check_version_compatibility function."""

    def test_basic_params_no_warnings(self):
        """Basic params produce no warnings."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        version = ToolVersion(parts=(0, 29, 1, 0))
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}}, caps, version
        )
        assert warnings == []

    def test_empty_params_no_warnings(self):
        """Empty params produce no warnings."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        version = ToolVersion(parts=(0, 29, 1, 0))
        warnings = check_version_compatibility({}, caps, version)
        assert warnings == []

    def test_none_version_no_warnings(self):
        """None detected version with basic params produces no warnings."""
        caps = VERSION_REGISTRY["0.29.1.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}}, caps, None
        )
        assert warnings == []


class TestAdbcVersionGating:
    """ADBC connection types were added one per FastBCP release."""

    @pytest.mark.parametrize(
        "version,expected",
        [
            ("0.32.4.0", set()),
            ("1.0.0.0", {"adbc_mssql"}),
            ("1.1.0.0", {"adbc_mssql", "adbc_pgsql"}),
            ("1.2.0.0", {"adbc_mssql", "adbc_pgsql", "adbc_oracle"}),
            ("1.3.0.0", {"adbc_mssql", "adbc_pgsql", "adbc_oracle", "adbc_netezza"}),
            ("1.4.0.0", {"adbc_mssql", "adbc_pgsql", "adbc_oracle", "adbc_netezza", "adbc_teradata"}),
            ("1.6.8.0", {"adbc_mssql", "adbc_pgsql", "adbc_oracle", "adbc_netezza", "adbc_teradata"}),
            ("1.7.0.0", {"adbc_mssql", "adbc_pgsql", "adbc_oracle", "adbc_netezza", "adbc_teradata",
                         "adbc_db2"}),
        ],
    )
    def test_registry_adbc_types(self, version, expected):
        caps = VERSION_REGISTRY[version]
        assert {t for t in caps.source_types if t.startswith("adbc_")} == expected

    def test_adbc_oracle_on_1_1_warns(self):
        caps = VERSION_REGISTRY["1.1.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_oracle"}}, caps, ToolVersion(parts=(1, 1, 4, 0))
        )
        assert len(warnings) == 1
        assert "1.2.0.0+" in warnings[0]
        assert "1.1.4.0" in warnings[0]

    def test_adbc_mssql_on_0_32_warns(self):
        caps = VERSION_REGISTRY["0.32.4.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_mssql"}}, caps, ToolVersion(parts=(0, 32, 4, 0))
        )
        assert warnings and "1.0.0.0+" in warnings[0]

    def test_adbc_oracle_on_1_2_no_warning(self):
        caps = VERSION_REGISTRY["1.2.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_oracle"}}, caps, ToolVersion(parts=(1, 2, 0, 0))
        )
        assert warnings == []

    def test_adbc_netezza_on_1_2_warns(self):
        caps = VERSION_REGISTRY["1.2.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_netezza"}}, caps, ToolVersion(parts=(1, 2, 0, 0))
        )
        assert warnings and "1.3.0.0+" in warnings[0]

    def test_dbpartition_on_1_2_warns(self):
        caps = VERSION_REGISTRY["1.2.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": "DBPartition"}},
            caps,
            ToolVersion(parts=(1, 2, 0, 0)),
        )
        assert len(warnings) == 1
        assert "DBPartition" in warnings[0] and "1.3.0.0+" in warnings[0]

    def test_dbpartition_on_1_3_no_warning(self):
        caps = VERSION_REGISTRY["1.3.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_pgsql"}, "options": {"method": "DBPartition"}},
            caps,
            ToolVersion(parts=(1, 3, 1, 0)),
        )
        assert warnings == []

    def test_dbpartition_only_from_1_3(self):
        assert "DBPartition" not in VERSION_REGISTRY["1.2.0.0"].parallelism_methods
        assert "DBPartition" in VERSION_REGISTRY["1.3.0.0"].parallelism_methods

    def test_adbc_teradata_on_1_3_warns(self):
        caps = VERSION_REGISTRY["1.3.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_teradata"}}, caps, ToolVersion(parts=(1, 3, 2, 0))
        )
        assert warnings and "1.4.0.0+" in warnings[0]

    def test_physical_on_1_3_warns(self):
        caps = VERSION_REGISTRY["1.3.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": "Physical"}},
            caps,
            ToolVersion(parts=(1, 3, 2, 0)),
        )
        assert len(warnings) == 1
        assert "Physical" in warnings[0] and "1.4.0.0+" in warnings[0]

    def test_physical_on_1_4_no_warning(self):
        caps = VERSION_REGISTRY["1.4.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "adbc_mssql"}, "options": {"method": "Physical"}},
            caps,
            ToolVersion(parts=(1, 4, 0, 0)),
        )
        assert warnings == []

    @pytest.mark.parametrize("method", ["Ctid", "Rowid", "Physloc", "NZDataSlice"])
    def test_engine_methods_deprecated_on_1_4(self, method):
        caps = VERSION_REGISTRY["1.4.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": method}},
            caps,
            ToolVersion(parts=(1, 4, 0, 0)),
        )
        assert len(warnings) == 1
        assert "deprecated" in warnings[0] and "Physical" in warnings[0]

    def test_engine_methods_not_deprecated_on_1_3(self):
        caps = VERSION_REGISTRY["1.3.0.0"]
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": "Ctid"}},
            caps,
            ToolVersion(parts=(1, 3, 2, 0)),
        )
        assert warnings == []

    def test_latest_registry_entry_is_1_7_5(self):
        latest = max(VERSION_REGISTRY, key=lambda v: tuple(int(x) for x in v.split(".")))
        assert latest == "1.7.5.0"


def _ver(version: str) -> ToolVersion:
    return ToolVersion.parse(version)


class TestFastBCP15To17:
    """FastBCP 1.5 (backup_mssql), 1.6 (backup_rman) and 1.7 (adbc_db2)."""

    @pytest.mark.parametrize(
        "version,backups",
        [
            ("1.4.0.0", set()),
            ("1.5.0.0", {"backup_mssql"}),
            ("1.6.0.0", {"backup_mssql", "backup_rman"}),
            ("1.7.0.0", {"backup_mssql", "backup_rman"}),
        ],
    )
    def test_registry_backup_types(self, version, backups):
        caps = VERSION_REGISTRY[version]
        assert {t for t in caps.source_types if t.startswith("backup_")} == backups

    def test_1_7_keeps_every_earlier_type_and_method(self):
        assert VERSION_REGISTRY["1.4.0.0"].source_types < VERSION_REGISTRY["1.7.0.0"].source_types
        assert (
            VERSION_REGISTRY["1.4.0.0"].parallelism_methods
            == VERSION_REGISTRY["1.7.0.0"].parallelism_methods
        )
        assert "hanaexport" not in VERSION_REGISTRY["1.7.0.0"].source_types
        assert "hana" in VERSION_REGISTRY["1.7.0.0"].source_types

    @pytest.mark.parametrize(
        "version,encryption,rman_paths",
        [
            ("1.5.0.0", False, False),
            ("1.6.0.0", False, False),
            ("1.6.6.0", True, False),
            ("1.6.8.0", True, True),
            ("1.7.0.0", True, True),
        ],
    )
    def test_patch_feature_flags(self, version, encryption, rman_paths):
        caps = VERSION_REGISTRY[version]
        assert caps.supports_backup_encryption is encryption
        assert caps.supports_backup_rman_paths is rman_paths

    @pytest.mark.parametrize(
        "source_type,registry_version,detected,minimum",
        [
            ("backup_mssql", "1.4.0.0", "1.4.2.0", "1.5.0.0+"),
            ("backup_rman", "1.5.0.0", "1.5.1.0", "1.6.0.0+"),
            ("adbc_db2", "1.6.8.0", "1.6.8.0", "1.7.0.0+"),
        ],
    )
    def test_new_type_on_older_binary_warns(self, source_type, registry_version, detected, minimum):
        warnings = check_version_compatibility(
            {"source": {"type": source_type}}, VERSION_REGISTRY[registry_version], _ver(detected)
        )
        assert len(warnings) == 1
        assert source_type in warnings[0] and minimum in warnings[0] and detected in warnings[0]

    @pytest.mark.parametrize("source_type", ["backup_mssql", "backup_rman", "adbc_db2"])
    def test_new_types_on_1_7_no_warning(self, source_type):
        warnings = check_version_compatibility(
            {"source": {"type": source_type}, "options": {"method": "None"}},
            VERSION_REGISTRY["1.7.0.0"],
            _ver("1.7.0.0"),
        )
        assert warnings == []

    def test_source_type_case_insensitive(self):
        warnings = check_version_compatibility(
            {"source": {"type": "ADBC_DB2"}}, VERSION_REGISTRY["1.6.8.0"], _ver("1.6.8.0")
        )
        assert warnings and "adbc_db2" in warnings[0]

    def test_encrypted_backup_before_1_6_6_warns(self):
        params = {"source": {"type": "backup_mssql", "user": "/keys/MyCert.pvk"}}
        warnings = check_version_compatibility(params, VERSION_REGISTRY["1.6.0.0"], _ver("1.6.5.0"))
        assert len(warnings) == 1 and "1.6.6.0+" in warnings[0]
        assert check_version_compatibility(
            params, VERSION_REGISTRY["1.6.6.0"], _ver("1.6.6.0")
        ) == []

    def test_plain_backup_mssql_on_1_5_no_warning(self):
        warnings = check_version_compatibility(
            {"source": {"type": "backup_mssql", "database": "tpch_*.bak"}},
            VERSION_REGISTRY["1.5.0.0"],
            _ver("1.5.1.0"),
        )
        assert warnings == []

    @pytest.mark.parametrize("database", ["l0/*;l1/**", "**", "l0\\*", "/backup/l0/*"])
    def test_rman_paths_before_1_6_8_warn(self, database):
        params = {"source": {"type": "backup_rman", "database": database}}
        warnings = check_version_compatibility(params, VERSION_REGISTRY["1.6.6.0"], _ver("1.6.7.0"))
        assert len(warnings) == 1 and "1.6.8.0+" in warnings[0]
        assert check_version_compatibility(
            params, VERSION_REGISTRY["1.6.8.0"], _ver("1.6.8.0")
        ) == []

    def test_rman_plain_pattern_on_1_6_0_no_warning(self):
        warnings = check_version_compatibility(
            {"source": {"type": "backup_rman", "database": "full_*;ctl_*"}},
            VERSION_REGISTRY["1.6.0.0"],
            _ver("1.6.0.0"),
        )
        assert warnings == []

    @pytest.mark.parametrize(
        "version,expected",
        [("1.6.0.0", "1.6.0.0"), ("1.6.5.0", "1.6.0.0"), ("1.6.7.0", "1.6.6.0"),
         ("1.6.9.0", "1.6.8.0"), ("1.7.2.0", "1.7.0.0")],
    )
    @patch("src.base.version_detector.subprocess.run")
    def test_patch_versions_resolve(self, mock_run, version, expected):
        mock_result = Mock()
        mock_result.stdout = f"FastBCP Version {version}\n"
        mock_result.stderr = ""
        mock_run.return_value = mock_result
        detector = VersionDetector(
            "/fake/binary",
            VERSION_REGISTRY,
            r"FastBCP\s+Version\s+(\d+\.\d+\.\d+\.\d+)",
            "FastBCP",
        )
        detector.detect()
        assert detector.capabilities == VERSION_REGISTRY[expected]

    def test_existing_method_checks_on_1_7(self):
        caps = VERSION_REGISTRY["1.7.0.0"]
        assert check_version_compatibility(
            {"source": {"type": "adbc_db2"}, "options": {"method": "DBPartition"}}, caps, _ver("1.7.0.0")
        ) == []
        assert check_version_compatibility(
            {"source": {"type": "backup_rman"}, "options": {"method": "Physical"}}, caps, _ver("1.7.0.0")
        ) == []
        deprecated = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": "Ctid"}}, caps, _ver("1.7.0.0")
        )
        assert len(deprecated) == 1 and "deprecated" in deprecated[0]

    @pytest.mark.parametrize("method", ["physical", "PHYSICAL", "dbpartition"])
    def test_method_case_insensitive(self, method):
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": method}},
            VERSION_REGISTRY["1.2.0.0"],
            _ver("1.2.0.0"),
        )
        assert len(warnings) == 1

    def test_engine_method_case_insensitive_deprecation(self):
        warnings = check_version_compatibility(
            {"source": {"type": "pgsql"}, "options": {"method": "ctid"}},
            VERSION_REGISTRY["1.7.0.0"],
            _ver("1.7.0.0"),
        )
        assert len(warnings) == 1 and "'Ctid' is deprecated" in warnings[0]
