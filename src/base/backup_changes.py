"""
``CHANGES(...)``: the changes of a table of a backup between two points of its
log (FastTransfer 1.3+), as FastTransfer reads the clause.

``SELECT ... FROM table CHANGES(FROMLSN:<lsn>, TOLSN:<lsn>, MODE:net)`` with
``backup_mssql``, ``FROMSCN`` / ``TOSCN`` with ``backup_rman``.
"""

import re
from typing import Optional

from .backup_asof import _live_sql

# CHANGES( ... ) after a name; that the name follows FROM is checked apart.
_CLAUSE = re.compile(
    r"(?<=[\w\]\"`])\s+(?P<clause>CHANGES\s*\(\s*(?P<body>[^)]*?)\s*\))",
    re.IGNORECASE,
)
_FROM_BEFORE = re.compile(r"\bFROM\s+(?P<name>[^()]*)$", re.IGNORECASE)
# One key of the clause: KEY:value, the value bare or in single quotes.
_KEY = re.compile(
    r"^\s*(?P<key>[A-Za-z_]+)\s*:\s*(?:'\s*(?P<quoted>[^'\s]+)\s*'|(?P<bare>[^'\s]+))\s*$"
)
CHANGES_MODES = ("all", "net", "deletes_only")
# ArpeOraBackup catalog views without an owner or of SYS: ALL_ and DBA_ of each.
_ORACLE_VIEWS = ("USERS", "TABLES", "TAB_COLUMNS", "CONSTRAINTS", "CONS_COLUMNS")


def _matches(sql: str) -> list:
    live = _live_sql(sql)
    return [m for m in _CLAUSE.finditer(live) if _FROM_BEFORE.search(live, 0, m.start())]


def _catalog_view(name: str, source_type: str) -> bool:
    parts = [p.strip().strip('"[]`').strip().upper() for p in name.split(".")]
    table = parts[-1]
    owner = parts[-2] if len(parts) > 1 else None
    if source_type == "backup_rman":
        return owner == "ARPEORABACKUP" or (
            owner in (None, "SYS")
            and any(table in (f"ALL_{v}", f"DBA_{v}") for v in _ORACLE_VIEWS)
        )
    return owner in ("SYS", "ARPEMSBACKUP")


def extract_changes(sql: Optional[str], source_type: str = "backup_mssql") -> tuple:
    """The query without its CHANGES(...) clause and what it asks for
    (``FROMLSN:a,TOLSN:b,MODE:net``; ``MODE:all`` for ``CHANGES()``), or
    (sql, None) when it has none.

    Raises ValueError for a clause FastTransfer refuses: an unknown or repeated
    key, several clauses, or a catalog view.
    """
    if not isinstance(sql, str):
        return sql, None
    matches = _matches(sql)
    if not matches:
        return sql, None
    again = "CHANGES(...) is given more than once in the query: a read is of the changes of one table"
    if len(matches) > 1:
        raise ValueError(again)
    match = matches[0]
    written = sql[match.start("clause"):match.end("clause")]
    body = sql[match.start("body"):match.end("body")]
    log = "SCN" if source_type == "backup_rman" else "LSN"
    takes = f"CHANGES takes FROM{log}:<{log.lower()}>, TO{log}:<{log.lower()}> and MODE:all|net|deletes_only, each once"
    keys, seen = [], set()
    for part in body.split(",") if body.strip() else []:
        parsed = _KEY.match(part)
        key = parsed.group("key").upper() if parsed else ""
        value = (parsed.group("quoted") or parsed.group("bare")) if parsed else ""
        if key in (f"FROM{log}", f"TO{log}"):
            # an SCN is a number; an LSN is left to the driver
            known = log == "LSN" or (value.isascii() and value.isdigit())
        else:
            known = key == "MODE" and value.lower() in CHANGES_MODES
        if not known or key in seen:
            raise ValueError(f"{takes}: {written}")
        seen.add(key)
        keys.append(f"{key}:{value.lower() if key == 'MODE' else value}")
    name = _FROM_BEFORE.search(_live_sql(sql), 0, match.start())
    view = sql[name.start("name"):match.start()].strip()
    if _catalog_view(view, source_type):
        raise ValueError(f"CHANGES(...) is for a table: {view} is a catalog view of the backup")
    stripped = sql[: match.start("clause")] + sql[match.end("clause"):]
    if _matches(stripped):
        raise ValueError(again)
    return stripped, ",".join(keys) or "MODE:all"


def changes_of(sql: Optional[str], source_type: str = "backup_mssql") -> Optional[str]:
    """What the CHANGES(...) clause of the query asks for, or None (also when it is malformed)."""
    try:
        return extract_changes(sql, source_type)[1]
    except ValueError:
        return None
