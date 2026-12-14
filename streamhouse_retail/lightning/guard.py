"""Read-only policy for Lightning queries. This is the security boundary of the query API.

Layer 1 (this module): reject anything that is not a single, plain SELECT over enabled tables, using a
tokenizer that understands quotes and comments (so `';'` inside a string is not a second statement and
`--` inside a string is not a comment). Layer 2 (db.query_limited): the database itself is read only,
only allows the enabled tables, and enforces a row cap and a time limit.

Like the real service, queries have no OFFSET and no COUNT or GROUP BY: Lightning is for current-state
lookups, and aggregates belong in Flink or on the Iceberg tables.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from streamhouse_retail.errors import QueryRejected

_TOKEN = re.compile(
    r"""\s+|--[^\n]*|/\*.*?\*/                      # whitespace and comments
    |'(?:[^']|'')*'                                  # string literal
    |"(?:[^"]|"")*"|`[^`]*`                          # quoted identifier
    |[A-Za-z_][A-Za-z0-9_]*                          # word
    |\d+(?:\.\d+)?                                   # number
    |<=|>=|<>|!=|\|\||.                              # operators, punctuation
    """, re.VERBOSE | re.DOTALL)

FORBIDDEN_WORDS = frozenset("""
    insert update delete drop alter create replace truncate attach detach pragma vacuum reindex analyze
    grant revoke copy call execute exec merge upsert begin commit rollback savepoint release set reset
    load_extension readfile writefile into offset group having union intersect except window over
    explain with recursive lateral join using natural returning
""".split())
FORBIDDEN_FUNCTIONS = frozenset("""
    count sum avg min max total group_concat string_agg array_agg pg_sleep pg_read_file lo_import lo_export
    load_extension readfile writefile randomblob zeroblob sleep dblink current_setting set_config
""".split())
FORBIDDEN_PREFIXES = ("sqlite_", "pg_", "information_schema")
MAX_LIMIT_DEFAULT = 200


@dataclass(frozen=True)
class CheckedQuery:
    sql: str            # normalised SQL that is safe to run (LIMIT always present and capped)
    tables: tuple[str, ...]
    limit: int


def tokenize(sql: str) -> list[str]:
    """Split into tokens, dropping whitespace and comments. Raises on an unterminated quote."""
    tokens = []
    pos = 0
    while pos < len(sql):
        m = _TOKEN.match(sql, pos)
        if not m or m.end() == pos:
            raise QueryRejected("could not parse the query")
        text = m.group(0)
        pos = m.end()
        if text.isspace() or text.startswith("--") or text.startswith("/*"):
            continue
        if text[0] in "'\"`" and (len(text) < 2 or text[-1] != text[0]):
            raise QueryRejected("unterminated quote")
        tokens.append(text)
    if sql.count("'") % 2 and not any(t.startswith("'") for t in tokens):
        raise QueryRejected("unterminated quote")
    return tokens


def _is_word(token: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token))


def check_query(sql: str, allowed_tables: set[str], max_rows: int = MAX_LIMIT_DEFAULT,
                max_chars: int = 2000) -> CheckedQuery:
    """Validate `sql` and return a normalised, capped query. Raises QueryRejected with a user-safe reason."""
    if not isinstance(sql, str) or not sql.strip():
        raise QueryRejected("empty query")
    if len(sql) > max_chars:
        raise QueryRejected(f"query is longer than {max_chars} characters")
    if "\x00" in sql:
        raise QueryRejected("invalid character in query")
    tokens = tokenize(sql)
    while tokens and tokens[-1] == ";":
        tokens.pop()
    if ";" in tokens:
        raise QueryRejected("only a single statement is allowed")
    if not tokens or tokens[0].lower() != "select":
        raise QueryRejected("only SELECT queries are allowed")

    allowed = {t.lower() for t in allowed_tables}
    tables: list[str] = []
    limit: int | None = None
    for i, tok in enumerate(tokens):
        low = tok.lower()
        if tok[0] in "\"`":
            low = tok[1:-1].lower()
            if low.startswith(FORBIDDEN_PREFIXES):
                raise QueryRejected("system tables are not available")
            continue
        if tok[0] == "'":
            continue
        if low in FORBIDDEN_WORDS:
            hint = " (aggregates are not supported; use the Iceberg tables for history)" if low in (
                "group", "having") else ""
            raise QueryRejected(f"'{tok.upper()}' is not allowed{hint}")
        if low.startswith(FORBIDDEN_PREFIXES):
            raise QueryRejected("system tables are not available")
        if low in FORBIDDEN_FUNCTIONS and i + 1 < len(tokens) and tokens[i + 1] == "(":
            raise QueryRejected(f"function {low}() is not allowed")
        if low in ("from",):
            if i + 1 >= len(tokens) or not _is_word(tokens[i + 1]):
                raise QueryRejected("FROM must name a table")
            name = tokens[i + 1].lower()
            if name not in allowed:
                raise QueryRejected(f"table '{tokens[i + 1]}' is not enabled; enabled: {', '.join(sorted(allowed))}")
            if tables or (i + 2 < len(tokens) and tokens[i + 2] == ","):
                raise QueryRejected("only one table per query is supported")
            tables.append(name)
        if low == "limit":
            if i + 1 >= len(tokens) or not tokens[i + 1].isdigit() or i + 2 != len(tokens):
                raise QueryRejected("LIMIT must be a plain number at the end of the query")
            limit = int(tokens[i + 1])
    if not tables:
        raise QueryRejected("query must read FROM an enabled table")
    if limit is None or limit > max_rows:
        if limit is not None:
            tokens = tokens[:-2]
        tokens += ["LIMIT", str(max_rows)]
        limit = max_rows
    if limit < 1:
        raise QueryRejected("LIMIT must be at least 1")
    return CheckedQuery(sql=" ".join(tokens), tables=tuple(tables), limit=limit)
