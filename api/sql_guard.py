"""Decides whether model-written SQL may run. It trusts nothing about the text.

This is the second of three locks. The first is the service account, which can only read
the dataset; the third is maximum_bytes_billed on each query.
"""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import OptimizeError, ParseError, TokenError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope

from fleet.schema import QUERYABLE

MAX_ROWS = 200

# Anything here means the text is not a plain read, wherever in the tree it appears.
_FORBIDDEN = (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Create, exp.Drop, exp.Alter,
              exp.TruncateTable, exp.Command, exp.Into, exp.Parameter, exp.Placeholder)


class UnsafeSQL(ValueError):
    """The message is shown to the model, so it can correct itself, and to the caller."""


def check(sql: str) -> str:
    """Return SQL that is safe to run, with a row limit, or raise UnsafeSQL."""
    try:
        statements = [s for s in sqlglot.parse(sql, read="bigquery") if s is not None]
    except (ParseError, TokenError) as exc:
        raise UnsafeSQL(f"not valid BigQuery SQL: {str(exc).splitlines()[0]}") from exc
    if len(statements) != 1:
        raise UnsafeSQL(f"expected exactly one statement, got {len(statements)}")
    tree = statements[0]
    if not isinstance(tree, exp.Query):
        raise UnsafeSQL("only SELECT queries are allowed")
    for node in tree.walk():
        if isinstance(node, _FORBIDDEN):
            raise UnsafeSQL(f"{type(node).__name__.upper()} is not allowed")

    # Tables that resolve to a CTE in their own scope. Comparing names is not enough:
    # `WITH dead_letter AS (SELECT * FROM dead_letter) ...` reads the real table inside.
    # Whatever the resolver does not vouch for counts as a real table.
    cte_references = {
        id(node) for scope in traverse_scope(tree)
        for node, source in scope.selected_sources.values()
        if isinstance(node, exp.Table) and isinstance(source, Scope)
    }
    for table in tree.find_all(exp.Table):
        # A table function (EXTERNAL_QUERY, ML.PREDICT, ...) parses as a Table around a
        # function call; its `this` is then not a plain identifier.
        if not isinstance(table.this, exp.Identifier):
            raise UnsafeSQL(f"table functions are not allowed: {table.sql('bigquery')}")
        if table.args.get("db") or table.args.get("catalog"):
            raise UnsafeSQL(f"use the bare table name, not {table.sql('bigquery')}")
        if id(table) not in cte_references and table.name not in QUERYABLE:
            raise UnsafeSQL(f"unknown table {table.name!r}; allowed: {', '.join(QUERYABLE)}")

    try:
        # Resolves every column against the schema, so an invented column is caught here
        # for nothing instead of by a round trip to BigQuery.
        qualify(tree.copy(), schema=QUERYABLE, dialect="bigquery",
                validate_qualify_columns=True, quote_identifiers=False)
    except OptimizeError as exc:
        raise UnsafeSQL(f"column check failed: {exc}") from exc

    # Wrapping, instead of editing the query's own LIMIT, works for every query shape.
    # The newline ends a trailing comment.
    return f"SELECT * FROM (\n{tree.sql('bigquery', comments=False)}\n) LIMIT {MAX_ROWS}"
