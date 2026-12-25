"""
``ASOF(...)``: a ``backup_mssql`` table at a point in time (FastTransfer 1.1.6+,
FastBCP 1.8.1+). Both products look for the clause the same way.
"""

import re
from typing import Optional

# ASOF( ... ) after a name, as the products look for it in the live SQL.
_ASOF_CLAUSE = re.compile(
    r"(?<=[\w\]\"`])\s+(?P<clause>ASOF\s*\(\s*(?P<body>[^)]*?)\s*\))",
    re.IGNORECASE,
)
# The body: lsn: or ts:, the value bare or between single quotes.
_ASOF_BODIES = (
    re.compile(r"^'\s*(?P<kind>lsn|ts)\s*:\s*(?P<value>[^'\s]+)\s*'$", re.IGNORECASE),
    re.compile(r"^(?P<kind>lsn|ts)\s*:\s*'(?P<value>[^'\s]+)'$", re.IGNORECASE),
    re.compile(r"^(?P<kind>lsn|ts)\s*:\s*(?P<value>[^'\s]+)$", re.IGNORECASE),
)


def _live_sql(sql: str, blank_quoted: bool = True) -> str:
    """The query with comments, string literals and quoted names blanked out,
    every character in its place (their delimiters kept). Without
    ``blank_quoted``, the comments only."""
    s = list(sql)
    n, i = len(s), 0
    while i < n:
        c = s[i]
        if c == "-" and i + 1 < n and s[i + 1] == "-":
            while i < n and s[i] != "\n":
                s[i] = " "
                i += 1
        elif c == "/" and i + 1 < n and s[i + 1] == "*":
            depth = 0
            while i < n:
                if s[i] == "/" and i + 1 < n and s[i + 1] == "*":
                    depth += 1
                    s[i] = s[i + 1] = " "
                    i += 2
                elif s[i] == "*" and i + 1 < n and s[i + 1] == "/":
                    s[i] = s[i + 1] = " "
                    i += 2
                    depth -= 1
                    if depth == 0:
                        break
                else:
                    s[i] = " "
                    i += 1
        elif c in ("'", '"', "["):
            close = "]" if c == "[" else c
            i += 1
            while i < n:
                if s[i] == close and not (i + 1 < n and s[i + 1] == close):
                    break
                if s[i] == close:
                    if blank_quoted:
                        s[i] = " "
                    i += 1
                if blank_quoted:
                    s[i] = " "
                i += 1
            i += 1
        else:
            i += 1
    return "".join(s)


def strip_comments(sql: str) -> str:
    """The query with its comments blanked out."""
    return _live_sql(sql, blank_quoted=False)


def extract_asof(sql: Optional[str]) -> tuple:
    """The query without its ASOF(...) clause and the point it names
    (``lsn:...`` / ``ts:...``), or (sql, None) when it has none.

    Raises ValueError for a clause that names no point, or for several clauses.
    """
    if not isinstance(sql, str):
        return sql, None
    matches = list(_ASOF_CLAUSE.finditer(_live_sql(sql)))
    if not matches:
        return sql, None
    if len(matches) > 1:
        raise ValueError(
            "ASOF(...) is given more than once in the query: a read is of one table at one point"
        )
    match = matches[0]
    body = sql[match.start("body"):match.end("body")]
    for pattern in _ASOF_BODIES:
        parsed = pattern.match(body)
        if parsed:
            point = f"{parsed.group('kind').lower()}:{parsed.group('value')}"
            return sql[: match.start("clause")] + sql[match.end("clause"):], point
    raise ValueError(f"ASOF takes lsn:<lsn> or ts:<YYYY-MM-DDTHH:MM:SS[.fff]>, not '{body}'")


def asof_point(sql: Optional[str]) -> Optional[str]:
    """The point of an ASOF(...) clause of the query, or None (also when the clause is malformed)."""
    try:
        return extract_asof(sql)[1]
    except ValueError:
        return None
