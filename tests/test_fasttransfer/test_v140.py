"""FastTransfer 1.4.0: DuckDB with the adbc_* and backup types, remote DuckDB (quack:)."""

import pytest
from pydantic import ValidationError

from src.base.version_detector import ToolVersion
from src.fasttransfer.command_builder import CommandBuilder, get_supported_combinations
from src.fasttransfer.tools import create_tools
from src.fasttransfer.validators import ADBC_TYPES, TransferRequest
from src.fasttransfer.version import VERSION_REGISTRY, check_version_compatibility
from src.instructions import INSTRUCTIONS


def _conn(conn_type, **extra):
    conn = {"type": conn_type, "server": "host", "database": "db", "schema": "s", "table": "t", "user": "u", "password": "p"}
    if conn_type.startswith("duckdb"):
        conn = {"type": conn_type, "server": "D:\\data\\x.duckdb", "database": "main", "schema": "main", "table": "t"}
    if conn_type.startswith("backup"):
        conn = {"type": conn_type, "server": "D:\\BACKUP", "database": "full.bak", "schema": "dbo", "table": "t"}
    conn.update(extra)
    return conn


def _warnings(source, target, version):
    return check_version_compatibility(
        {"source": source, "target": target}, VERSION_REGISTRY[version], ToolVersion.parse(version)
    )


PAIRS = (
    [(a, "duckdb") for a in sorted(ADBC_TYPES)]
    + [("backup_mssql", "duckdb"), ("backup_rman", "duckdb")]
    + [(d, a) for d in ("duckdb", "duckdbstream") for a in sorted(ADBC_TYPES)]
)


@pytest.mark.parametrize("source,target", PAIRS)
def test_pair_accepted_from_140(source, target):
    s, t = _conn(source), _conn(target)
    assert TransferRequest(source=s, target=t).target.type == target
    assert _warnings(s, t, "1.4.0.0") == []
    before = _warnings(s, t, "1.3.0.0")
    assert len(before) == 1 and "1.4.0.0" in before[0]


@pytest.mark.parametrize("source,target", [("backup_mssql", "msbulk"), ("adbc_mssql", "pgcopy"), ("mssql", "adbc_db2")])
def test_other_mixes_stay_refused(source, target):
    with pytest.raises(ValidationError):
        TransferRequest(source=_conn(source), target=_conn(target))


def test_native_duckdb_pairs_do_not_warn():
    assert _warnings(_conn("mssql"), _conn("duckdb"), "1.3.0.0") == []
    assert _warnings(_conn("duckdbstream"), _conn("msbulk"), "1.3.0.0") == []


@pytest.mark.parametrize("side", ["source", "target"])
def test_quack(side):
    remote = _conn("duckdb", server="quack:duckhost:9494", password="token")
    other = _conn("mssql") if side == "target" else _conn("msbulk")
    s, t = (remote, other) if side == "source" else (other, remote)
    TransferRequest(source=s, target=t)
    assert _warnings(s, t, "1.4.0.0") == []
    before = _warnings(s, t, "1.3.0.0")
    assert len(before) == 1 and "quack:" in before[0]


def test_work_tables():
    arguments = {"source": _conn("adbc_mssql"), "options": {"use_work_tables": True}}
    TransferRequest(target=_conn("duckdb"), **arguments)
    with pytest.raises(ValidationError, match="quack:"):
        TransferRequest(target=_conn("duckdb", server="quack:duckhost"), **arguments)


@pytest.mark.asyncio
@pytest.mark.parametrize("source,target,expected", [
    ("adbc_mssql", "duckdb", "FASTTRANSFER_DUCKDB_STORAGE_VERSION"),
    ("duckdbstream", "adbc_db2", "duckdbstream"),
    ("backup_mssql", "duckdb", "FASTTRANSFER_DUCKDB_STORAGE_VERSION"),
])
async def test_workflow(source, target, expected):
    builder = CommandBuilder("/nonexistent/FastTransfer")
    builder.version_detector._detected_version = ToolVersion.parse("1.4.0.0")
    builder.version_detector._detection_done = True
    _, handler = create_tools(builder, {"timeout": 60, "log_dir": None, "path": "/nonexistent/FastTransfer"})
    result = await handler("fasttransfer_info", {"action": "workflow", "source_type": source, "target_type": target})
    content = result[0] if isinstance(result, tuple) else result
    text = "\n".join(c.text for c in content)
    assert expected in text and "1.4+" in text and "is refused**" not in text


def test_combinations_and_instructions():
    combinations = get_supported_combinations()
    assert any("adbc_*" in t for t in combinations["DuckDB"])
    assert "FastTransfer 1.4 notes" in INSTRUCTIONS
    assert "FASTTRANSFER_TERADATA_STAGING_TABLE" in INSTRUCTIONS
