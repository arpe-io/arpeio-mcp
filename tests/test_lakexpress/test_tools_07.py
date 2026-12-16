"""LakeXpress 0.7.0 and 0.7.1: options, limits, warnings, notes, instructions."""

import pytest
from pydantic import ValidationError

from src.base.version_detector import ToolVersion
from src.instructions import INSTRUCTIONS
from src.lakexpress.command_builder import CommandBuilder, suggest_workflow
from src.lakexpress.tools import create_tools
from src.lakexpress.validators import ConfigCreateParams, SyncParams
from src.lakexpress.version import VERSION_REGISTRY

BASE = {
    "auth_file": "auth.json",
    "log_db_auth_id": "lxdb",
    "source_db_auth_id": "src",
    "output_dir": "/data/out",
}
SYNC = {"sync_id": "s1", "auth_file": "auth.json", "log_db_auth_id": "lxdb"}


def _create(version=None):
    builder = CommandBuilder("/nonexistent/LakeXpress")
    if version is not None:
        detector = builder.version_detector
        detector._detection_done = True
        detector._detected_version = ToolVersion.parse(version)
    return create_tools(
        builder,
        {"timeout": 60, "log_dir": "./logs", "path": "/nonexistent/LakeXpress", "fastbcp_dir_path": ""},
    )


def _text(result):
    content = result[0] if isinstance(result, tuple) else result
    return "\n".join(c.text for c in content)


async def _preview(version, command, **params):
    _tools, handler = _create(version)
    base = BASE if command == "config_create" else SYNC
    return await handler(
        "lakexpress_preview_command", {"command": command, command: {**base, **params}}
    )


async def _info(version, **args):
    _tools, handler = _create(version)
    return _text(await handler("lakexpress_info", args))


def _notes(source="oracle", destination="s3", target=None):
    return "\n".join(suggest_workflow(source, destination, target)["notes"])


class TestRegistry:
    def test_latest_is_071(self):
        assert max(VERSION_REGISTRY, key=lambda v: tuple(map(int, v.split(".")))) == "0.7.1"

    @pytest.mark.parametrize(
        "version,v070,v071", [("0.6.16", False, False), ("0.7.0", True, False), ("0.7.1", True, True)]
    )
    def test_flags(self, version, v070, v071):
        caps = VERSION_REGISTRY[version]
        for flag in (
            "supports_publish_n_jobs",
            "supports_parquet_row_group_size",
            "supports_resume_force",
            "publishes_per_table",
            "keeps_every_increment",
        ):
            assert getattr(caps, flag) is v070, flag
        assert caps.supports_oracle_scn_bound is v071

    @pytest.mark.asyncio
    async def test_version_action_lists_the_flags(self):
        text = await _info("0.7.0", action="version")
        assert "- Publish Jobs (--publish_n_jobs): Yes" in text
        assert "- Resume --force: Yes" in text
        assert "- Oracle ORA_ROWSCN Bound from the Current SCN: No" in text


class TestLimits:
    @pytest.mark.parametrize(
        "name,low,high", [("publish_n_jobs", 1, 256), ("parquet_row_group_size", 1, 100_000_000)]
    )
    def test_bounds_in_model_and_schema(self, name, low, high):
        for value in (low, high):
            assert getattr(ConfigCreateParams(**BASE, **{name: value}), name) == value
        for value in (low - 1, high + 1):
            with pytest.raises(ValidationError):
                ConfigCreateParams(**BASE, **{name: value})
        tools, _ = _create()
        tool = next(t for t in tools if t.name == "lakexpress_preview_command")
        prop = tool.inputSchema["properties"]["config_create"]["properties"][name]
        assert (prop["minimum"], prop["maximum"]) == (low, high)

    def test_force_needs_resume(self):
        with pytest.raises(ValidationError, match="resume"):
            SyncParams(**SYNC, force=True)
        assert SyncParams(**SYNC, resume=True, force=True).force is True


class TestPreview:
    @pytest.mark.asyncio
    async def test_config_create_options(self):
        _content, structured = await _preview(
            "0.7.0", "config_create", publish_n_jobs=4, parquet_row_group_size=500_000
        )
        command = structured["command"]
        assert command[command.index("--publish_n_jobs") + 1] == "4"
        assert command[command.index("--parquet_row_group_size") + 1] == "500000"
        assert structured["warnings"] == []
        assert "Snowflake" in structured["explanation"]

    @pytest.mark.asyncio
    async def test_options_absent_by_default(self):
        _content, structured = await _preview(None, "config_create")
        assert not {"--publish_n_jobs", "--parquet_row_group_size"} & set(structured["command"])

    @pytest.mark.asyncio
    async def test_resume_force(self):
        _content, structured = await _preview("0.7.0", "sync", resume=True, force=True)
        command = structured["command"]
        assert command[command.index("--resume") + 1] == "--force"
        assert structured["warnings"] == []
        assert "no other process" in structured["explanation"]

    @pytest.mark.asyncio
    async def test_force_without_resume_is_an_error(self):
        _content, structured = await _preview("0.7.0", "sync", force=True)
        assert structured["status"] == "error"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "command,params,flag",
        [
            ("config_create", {"publish_n_jobs": 4}, "--publish_n_jobs"),
            ("config_create", {"parquet_row_group_size": 1000}, "--parquet_row_group_size"),
            ("sync", {"resume": True, "force": True}, "--force"),
        ],
    )
    async def test_warning_before_070(self, command, params, flag):
        _content, structured = await _preview("0.6.16", command, **params)
        assert len(structured["warnings"]) == 1
        assert flag in structured["warnings"][0] and "0.7.0+" in structured["warnings"][0]


class TestWorkflow:
    @pytest.mark.parametrize("target", ["redshift", "databricks", "fabric"])
    @pytest.mark.asyncio
    async def test_increments_lost_before_070(self, target):
        args = {"action": "workflow", "source_type": "sqlserver", "destination": "s3", "publish_target": target}
        assert "only the rows of its last run" in await _info("0.6.16", **args)
        assert "## Version Compatibility Warnings" not in await _info("0.7.0", **args)

    def test_snowflake_notes(self):
        notes = _notes("sqlserver", "s3", "snowflake")
        assert "publishes each table as soon as its export completes" in notes
        assert "--publish_n_jobs" in notes
        assert "publishes each table as soon as" not in _notes("sqlserver", "s3", "bigquery")

    def test_oracle_scn_note(self):
        notes = _notes("oracle")
        for needle in ("ORA_ROWSCN", "0.7.1", "V_$DATABASE", "DBMS_FLASHBACK"):
            assert needle in notes, needle
        assert "ORA_ROWSCN" not in _notes("postgresql")

    def test_resume_note_on_every_workflow(self):
        for source in ("oracle", "mysql"):
            assert "--resume --force" in _notes(source)


class TestInstructions:
    def _section(self):
        assert "## LakeXpress 0.7 notes" in INSTRUCTIONS
        return " ".join(INSTRUCTIONS.split("## LakeXpress 0.7 notes")[1].split("\n## ")[0].split())

    def test_section(self):
        section = self._section()
        for needle in ("publish_n_jobs", "parquet_row_group_size", "FASTBCP_RGSIZE", "`force`",
                       "exits 45", "Redshift", "Databricks", "Fabric Warehouse", "FastBCP 1.8.1",
                       "V_$DATABASE", "Partition-level sync"):
            assert needle in section, needle

    def test_bundled_fastbcp_is_up_to_date(self):
        text = " ".join(INSTRUCTIONS.split())
        assert "1.7.1 in 0.6.12 to 0.7.0" in text
        assert "1.7.1 from 0.6.12" not in text
