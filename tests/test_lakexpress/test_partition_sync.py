"""Partition-level incremental sync of LakeXpress 0.7.1."""

from unittest.mock import patch

import pytest
from pydantic import ValidationError

from src.base.version_detector import ToolVersion
from src.lakexpress.command_builder import CommandBuilder
from src.lakexpress.validators import LakeXpressRequest
from src.lakexpress.version import (
    VERSION_REGISTRY,
    check_version_compatibility,
)

SPEC = (
    "table=dbo.History;partition_column=TagName;partition_source=tags.csv;"
    "column=DateTime;type=datetime;start=2026-01-01"
)
IDS = {"auth_file": "auth.json", "log_db_auth_id": "lxdb"}


def _create(**options):
    return LakeXpressRequest(
        command="config_create",
        config_create={**IDS, "source_db_auth_id": "src", "output_dir": "/out", **options},
    )


def _reset(**options):
    return LakeXpressRequest(
        command="sync_reset_partition",
        sync_reset_partition={**IDS, "sync_id": "s", "table": "dbo.History", **options},
    )


@pytest.fixture
def build(tmp_path):
    binary = tmp_path / "LakeXpress"
    binary.write_text("")
    binary.chmod(0o755)
    with patch("src.lakexpress.command_builder.BaseVersionDetector") as detector:
        detector.return_value.detect.return_value = ToolVersion(parts=(0, 7, 1))
        detector.return_value.capabilities = VERSION_REGISTRY["0.7.1"]
        return CommandBuilder(str(binary)).build_command


def test_config_create_options(build):
    command = build(_create(
        incremental_partition_config=[SPEC, SPEC.replace("dbo.History", "dbo.Other")],
        incremental_partition_safety_lag=0,
        incremental_partition_tz_column="wwTimeZone",
        incremental_partition_tz_value="LOCAL",
    ))
    assert command.count("--incremental_partition_config") == 2
    assert command[command.index("--incremental_partition_config") + 1] == SPEC
    for option, value in (("safety_lag", "0"), ("tz_column", "wwTimeZone"), ("tz_value", "LOCAL")):
        assert command[command.index(f"--incremental_partition_{option}") + 1] == value


def test_no_option_by_default(build):
    assert not [a for a in build(_create()) if "partition" in a]


@pytest.mark.parametrize("spec, message", [
    (SPEC.replace("table=dbo.History;", ""), "missing table"),
    (SPEC.replace("partition_source=tags.csv;", ""), "one of partition_source"),
    (SPEC + ";partition_source_table=dbo.Tag", "one of partition_source"),
    (SPEC.replace("type=datetime", "type=bigint"), "type must be datetime"),
])
def test_wrong_config_is_refused(spec, message):
    with pytest.raises(ValidationError, match=message):
        _create(incremental_partition_config=[spec])


def test_reset_partition(build):
    command = build(_reset(partition_values="Pump.1,Pump.2"))
    assert command[1] == "sync[reset_partition]"
    assert command[command.index("--partition_values") + 1] == "Pump.1,Pump.2"
    assert "--all_partitions" not in command
    command = build(_reset(all_partitions=True))
    assert "--all_partitions" in command and "--partition_values" not in command


@pytest.mark.parametrize("options", [{}, {"partition_values": "A", "all_partitions": True}])
def test_reset_needs_one_choice(options):
    with pytest.raises(ValidationError, match="Give one of"):
        _reset(**options)


@pytest.mark.parametrize("command, params", [
    ("config_create", {"incremental_partition_config": [SPEC]}),
    ("sync_reset_partition", {"table": "dbo.History"}),
])
def test_warning_before_0_7_1(command, params):
    old = check_version_compatibility(
        command, params, VERSION_REGISTRY["0.7.0"], ToolVersion(parts=(0, 7, 0)))
    assert len(old) == 1 and "requires LakeXpress 0.7.1+" in old[0]
    assert not check_version_compatibility(
        command, params, VERSION_REGISTRY["0.7.1"], ToolVersion(parts=(0, 7, 1)))


def test_registry():
    assert "sync_reset_partition" in VERSION_REGISTRY["0.7.1"].commands
    assert "sync_reset_partition" not in VERSION_REGISTRY["0.7.0"].commands
