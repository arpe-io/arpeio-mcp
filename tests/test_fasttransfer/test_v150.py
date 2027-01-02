"""FastTransfer 1.5.0: load mode Merge with key_columns, map_method on every target."""

import pytest
from pydantic import ValidationError

from src.base.version_detector import ToolVersion
from src.fasttransfer.command_builder import CommandBuilder
from src.fasttransfer.tools import create_tools
from src.fasttransfer.validators import TransferRequest
from src.fasttransfer.version import VERSION_REGISTRY, check_version_compatibility
from src.instructions import INSTRUCTIONS

MSSQL = {"type": "mssql", "server": "host", "database": "db", "schema": "dbo", "table": "t", "user": "u", "password": "p"}
PGCOPY = {**MSSQL, "type": "pgcopy"}
ADBC = {**MSSQL, "type": "adbc_pgsql"}


def _backup(query, conn_type="backup_mssql", **extra):
    return {"type": conn_type, "server": "D:\\BACKUP", "database": "full.bak;log_*.trn", "query": query, **extra}


def _options(**options):
    return {"load_mode": "Merge", **options}


def _warnings(source, target, options, version):
    return check_version_compatibility(
        {"source": source, "target": target, "options": options}, VERSION_REGISTRY[version], ToolVersion.parse(version)
    )


def _command(**options):
    request = TransferRequest(source=MSSQL, target=PGCOPY, options=options)
    return CommandBuilder("/nonexistent/FastTransfer").build_command(request)


def _tools(version="1.5.0.0"):
    builder = CommandBuilder("/nonexistent/FastTransfer")
    builder.version_detector._detected_version = ToolVersion.parse(version)
    builder.version_detector._detection_done = True
    return create_tools(builder, {"timeout": 60, "log_dir": None, "path": "/nonexistent/FastTransfer"})


async def _text(handler, tool, arguments):
    result = await handler(tool, arguments)
    content = result[0] if isinstance(result, tuple) else result
    return "\n".join(c.text for c in content)


def test_command():
    command = _command(load_mode="Merge", key_columns="order_id, line_number", map_method="Name")
    assert command[command.index("--loadmode") + 1] == "Merge"
    assert command[command.index("--keycolumns") + 1] == "order_id, line_number"
    assert "--keycolumns" not in _command(load_mode="Merge")


def test_version():
    assert _warnings(MSSQL, PGCOPY, _options(key_columns="id"), "1.5.0.0") == []
    before = _warnings(MSSQL, PGCOPY, _options(key_columns="id"), "1.4.0.0")
    assert len(before) == 1 and "'Merge' requires FastTransfer 1.5.0.0+" in before[0]


def test_options_not_used():
    assert "key_columns" in _warnings(MSSQL, PGCOPY, {"load_mode": "Append", "key_columns": "id"}, "1.5.0.0")[0]
    assert "use_work_tables" in _warnings(MSSQL, PGCOPY, _options(use_work_tables=True), "1.5.0.0")[0]


@pytest.mark.parametrize("source,target,warns", [
    (PGCOPY, PGCOPY, True),
    (MSSQL, {**MSSQL, "type": "pgsql"}, True),
    (MSSQL, PGCOPY, False),
    (PGCOPY, {**MSSQL, "type": "msbulk"}, False),
])
def test_map_by_name_before_150(source, target, warns):
    options = {"map_method": "Name"}
    assert [("wrong columns" in w) for w in _warnings(source, target, options, "1.4.0.0")] == [True] * warns
    assert _warnings(source, target, options, "1.5.0.0") == []
    assert _warnings(source, target, {"map_method": "Position"}, "1.4.0.0") == []


@pytest.mark.parametrize("clause,accepted", [
    ("CHANGES(FROMLSN:0000002E:00000191:0001, MODE:net)", True),
    ("CHANGES(MODE:NET)", True),
    ("", True),
    ("CHANGES()", False),
    ("CHANGES(MODE:all)", False),
    ("CHANGES(MODE:deletes_only)", False),
])
def test_changes(clause, accepted):
    arguments = {"source": _backup(f"SELECT * FROM dbo.t {clause}"), "target": ADBC}
    TransferRequest(**arguments, options={"load_mode": "Append"})
    if accepted:
        TransferRequest(**arguments, options=_options())
    else:
        with pytest.raises(ValidationError, match="MODE:net"):
            TransferRequest(**arguments, options=_options())


def test_changes_in_the_connect_string():
    source = {
        "type": "backup_rman", "database": "l0;arch", "schema": "LAB", "table": "ORDERS",
        "connect_string": "adbc.arpeorabackup.path=/b;adbc.arpeorabackup.changes=MODE:{}",
    }
    for mode, accepted in (("net", True), ("all", False)):
        given = {**source, "connect_string": source["connect_string"].format(mode)}
        if accepted:
            TransferRequest(source=given, target=ADBC, options=_options())
        else:
            with pytest.raises(ValidationError, match="MODE:net"):
                TransferRequest(source=given, target=ADBC, options=_options())


@pytest.mark.asyncio
@pytest.mark.parametrize("source,target,expected,absent", [
    ("mssql", "pgcopy", "`Merge` (FastTransfer 1.5+)", "MODE:net"),
    ("backup_mssql", "adbc_pgsql", "MODE:net", "FINAL"),
    ("mssql", "clickhousebulk", "FINAL", "MODE:net"),
])
async def test_workflow(source, target, expected, absent):
    _, handler = _tools()
    text = await _text(handler, "fasttransfer_info", {"action": "workflow", "source_type": source, "target_type": target})
    merge = text[text.index("### Load mode"):].split("###")[1]
    assert expected in merge and absent not in merge


@pytest.mark.asyncio
@pytest.mark.parametrize("source,expected", [
    (MSSQL, "the target rows absent from the source are kept"),
    (_backup("SELECT * FROM dbo.t CHANGES(MODE:net)"), "are deleted from the target"),
])
async def test_preview(source, expected):
    _, handler = _tools()
    target = ADBC if source["type"].startswith("backup") else PGCOPY
    text = await _text(handler, "fasttransfer_preview_transfer", {
        "source": source, "target": target, "options": _options(key_columns="order_id", map_method="Name"),
    })
    assert "MERGE by key (order_id)" in text and expected in text and "--keycolumns" in text


def test_schema_and_instructions():
    tools, _ = _tools()
    schema = str(next(t for t in tools if t.name == "fasttransfer_preview_transfer").inputSchema)
    assert "'Merge'" in schema and "'key_columns'" in schema
    assert "FastTransfer 1.5 notes" in INSTRUCTIONS
    assert "FASTTRANSFER_MERGE_TEMP_TABLE_TYPE" in INSTRUCTIONS
