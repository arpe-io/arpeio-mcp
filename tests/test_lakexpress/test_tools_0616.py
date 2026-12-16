"""Preview and info output for the LakeXpress 0.6.10 - 0.6.16 features."""

import pytest

from src.base.version_detector import ToolVersion
from src.lakexpress.command_builder import CommandBuilder
from src.lakexpress.tools import create_tools


def _handler(version=None):
    """Preview-only handler; with a version, act as if that binary was detected."""
    builder = CommandBuilder("/nonexistent/LakeXpress")
    if version is not None:
        detector = builder.version_detector
        detector._detection_done = True
        detector._detected_version = ToolVersion.parse(version)
    _tools, handler = create_tools(
        builder,
        {"timeout": 60, "log_dir": "./logs", "path": "/nonexistent/LakeXpress", "fastbcp_dir_path": ""},
    )
    return handler


def _text(result):
    content = result[0] if isinstance(result, tuple) else result
    return "\n".join(c.text for c in content)


def _config_create(**kwargs):
    params = {
        "auth_file": "auth.json",
        "log_db_auth_id": "lxdb",
        "source_db_auth_id": "src",
        "output_dir": "/data/out",
    }
    params.update(kwargs)
    return {"command": "config_create", "config_create": params}


@pytest.mark.asyncio
async def test_lz4raw_warning_against_0615():
    text = _text(await _handler("0.6.15")("lakexpress_preview_command", _config_create(compression_type="Lz4Raw")))
    assert "## Version Compatibility Warnings" in text
    assert "Lz4Raw requires LakeXpress 0.6.16+" in text


@pytest.mark.asyncio
async def test_lz4raw_no_warning_against_0616():
    text = _text(await _handler("0.6.16")("lakexpress_preview_command", _config_create(compression_type="Lz4Raw")))
    assert "Version Compatibility Warnings" not in text
    assert "--compression_type Lz4Raw" in text


@pytest.mark.asyncio
async def test_lz4_explained_as_deprecated():
    text = _text(await _handler()("lakexpress_preview_command", _config_create(compression_type="Lz4")))
    assert "prefer Lz4Raw" in text


@pytest.mark.asyncio
async def test_degree_zero_warning_against_0612():
    text = _text(await _handler("0.6.12")("lakexpress_preview_command", _config_create(fastbcp_p=0)))
    assert "--fastbcp_p 0 asks FastBCP to size the export" in text
    assert "every core of the machine" in text


@pytest.mark.asyncio
async def test_negative_degree_with_n_jobs_explained():
    text = _text(await _handler("0.6.16")("lakexpress_preview_command", _config_create(fastbcp_p=-2, n_jobs=4)))
    assert "Version Compatibility Warnings" not in text
    assert "cores of the machine divided by 2" in text
    assert "more streams than there are cores" in text
    assert "-p -2" in text


@pytest.mark.asyncio
async def test_degree_out_of_range_is_an_error():
    result = await _handler()("lakexpress_preview_command", _config_create(fastbcp_p=2000))
    _content, structured = result
    assert structured["status"] == "error"


@pytest.mark.asyncio
async def test_timepartition_warning_against_0614():
    args = _config_create(fastbcp_table_config="dbo.orders:Timepartition:o_orderdate:16")
    text = _text(await _handler("0.6.14")("lakexpress_preview_command", args))
    assert "fixed in 0.6.15" in text


@pytest.mark.asyncio
async def test_timepartition_no_warning_against_0615():
    args = _config_create(fastbcp_table_config="dbo.orders:Timepartition:o_orderdate:16")
    text = _text(await _handler("0.6.15")("lakexpress_preview_command", args))
    assert "Version Compatibility Warnings" not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["sync", "sync_export"])
async def test_debug_log_level_explained(command):
    args = {
        "command": command,
        command: {
            "sync_id": "s1",
            "auth_file": "auth.json",
            "log_db_auth_id": "lxdb",
            "log_level": "DEBUG",
        },
    }
    text = _text(await _handler()("lakexpress_preview_command", args))
    assert "FastBCP also logs at Debug level" in text


@pytest.mark.asyncio
async def test_info_log_level_not_explained():
    args = {
        "command": "sync",
        "sync": {"sync_id": "s1", "auth_file": "auth.json", "log_db_auth_id": "lxdb", "log_level": "INFO"},
    }
    text = _text(await _handler()("lakexpress_preview_command", args))
    assert "Debug level" not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["db2", "netezza"])
async def test_workflow_warns_new_source_against_0612(source):
    args = {"action": "workflow", "source_type": source, "destination": "s3"}
    text = _text(await _handler("0.6.12")("lakexpress_info", args))
    assert "## Version Compatibility Warnings" in text
    assert "requires LakeXpress 0.6.14+" in text


@pytest.mark.asyncio
@pytest.mark.parametrize("version", ["0.6.14", None])
async def test_workflow_no_warning_for_db2_from_0614(version):
    args = {"action": "workflow", "source_type": "db2", "destination": "s3"}
    text = _text(await _handler(version)("lakexpress_info", args))
    assert "Version Compatibility Warnings" not in text


@pytest.mark.asyncio
async def test_version_lists_new_flags():
    text = _text(await _handler()("lakexpress_info", {"action": "version"}))
    assert "`Lz4Raw`" in text
    assert "`db2`" in text and "`netezza`" in text
    assert "Sends --method Physical: Yes" in text
    assert "Parallel Degree 0 / Negative: Yes" in text


def _lakexpress_06_notes():
    from src.instructions import INSTRUCTIONS

    section = INSTRUCTIONS.split("## LakeXpress 0.6 notes")[1].split("\n## ")[0]
    return " ".join(section.split())


@pytest.mark.parametrize(
    "fragment",
    [
        "1.7.1 in 0.6.12 to 0.7.0",
        "48 when every export succeeded but the CDM metadata",
        "use 0.6.15+ for these methods",
        '"ds_type": "db2"',
        "has not yet been run against a Netezza server",
        "LakeXpress sends `--method Physical` to FastBCP",
        "-1023 to 1023",
        "`Lz4Raw` is the Parquet `LZ4_RAW` codec",
        "also runs FastBCP at Debug level",
        "`s3:DeleteObject`",
        "`<sub_path>/<schema>/<table>/<run folder>/`",
        "No files found",
    ],
)
def test_server_instructions_lakexpress_06_notes(fragment):
    assert fragment in _lakexpress_06_notes()


def test_server_instructions_parallelism_methods():
    from src.instructions import INSTRUCTIONS

    section = " ".join(
        INSTRUCTIONS.split("## Parallelism in LakeXpress")[1].split("\n## ")[0].split()
    )
    assert "`Physical`" in section
    assert "`DBPartition`" in section
    assert "sent as `Physical` from 0.6.16" in section
