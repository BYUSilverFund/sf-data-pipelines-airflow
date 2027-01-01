"""Structured read-only PostgreSQL queries for failure diagnosis."""

import json
import os
import re
import time
from contextlib import closing

import psycopg2
from psycopg2 import sql

MAX_RESULT_BYTES = 8000

# Account mapping used by the data pipeline; Quant Paper is excluded from the
# aggregate-return integrity check.
ACTIVE_FUNDS = {
    "U4297056": "undergrad",
    "U12702120": "quant",
    "U10797691": "brigham_capital",
    "U12702064": "grad",
}
PAPER_ACCOUNT = "DU8843649"


class DiagnosticQueryError(ValueError):
    """A safe, user-visible validation or query-limit error."""


TABLES = {
    "all_fund_returns": ["date", "value", "return", "dividends"],
    "delta_nav": [
        "date",
        "client_account_id",
        "starting_value",
        "ending_value",
        "deposits_withdrawals",
        "dividends",
    ],
    "positions": [
        "report_date",
        "client_account_id",
        "asset_class",
        "symbol",
        "mark_price",
        "quantity",
    ],
    "holding_returns": [
        "date",
        "client_account_id",
        "ticker",
        "weight",
        "shares",
        "price",
        "value",
        "return",
        "dividends",
    ],
    "fund_returns": ["date", "client_account_id", "value", "return", "dividends"],
    "trades": [
        "report_date",
        "client_account_id",
        "symbol",
        "quantity",
        "trade_price",
        "buy_sell",
        "trade_datetime",
    ],
    "dividends": [
        "report_date",
        "client_account_id",
        "symbol",
        "ex_date",
        "pay_date",
        "gross_amount",
        "net_amount",
    ],
    "historical_data": [
        "report_date",
        "symbol",
        "mark_price",
        "daily_return",
        "currency",
    ],
    "benchmark": ["date", "ticker", "adjusted_close", "return", "dividends_per_share"],
    "calendar": ["date"],
    "risk_free_rate": ["date", "return"],
}
OPERATORS = {"eq": "=", "ne": "<>", "lt": "<", "lte": "<=", "gt": ">", "gte": ">="}
AGGREGATES = {"count", "min", "max", "sum", "avg"}
DATE_COLUMNS = {"date", "report_date", "ex_date", "pay_date"}
TEXT_COLUMNS = {
    "client_account_id",
    "asset_class",
    "symbol",
    "ticker",
    "buy_sell",
    "currency",
}


def configured_tables():
    return (
        sorted(TABLES)
        if all(
            os.getenv(n) for n in ("DB_ENDPOINT", "DB_NAME", "DB_USER", "DB_PASSWORD")
        )
        else []
    )


def _connection():
    conn = psycopg2.connect(
        host=os.environ["DB_ENDPOINT"],
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        port=os.getenv("DB_PORT", "5432"),
        connect_timeout=5,
    )
    try:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute("SET LOCAL lock_timeout = '1s'")
            cur.execute("SET LOCAL search_path = pg_catalog")
        return conn
    except Exception:
        conn.close()
        raise


def inspect_fund_freshness():
    """Return the latest data date for each active fund and table."""
    with closing(_connection()) as conn, conn.cursor() as cur:
        freshness = {}
        for table, date_column in (
            ("delta_nav", "date"),
            ("positions", "report_date"),
            ("holding_returns", "date"),
            ("fund_returns", "date"),
        ):
            cur.execute(
                sql.SQL(
                    "SELECT client_account_id, MAX({}) FROM public.{} "
                    "WHERE client_account_id = ANY(%s) GROUP BY client_account_id"
                ).format(sql.Identifier(date_column), sql.Identifier(table)),
                (list(ACTIVE_FUNDS),),
            )
            dates = dict(cur.fetchall())
            freshness[table] = {
                name: str(dates[account]) if account in dates else None
                for account, name in ACTIVE_FUNDS.items()
            }
    return {"fund_latest_dates_current_snapshot": freshness}


def inspect_aggregate_returns():
    """Find mismatched aggregate returns and funds missing on those dates."""
    with closing(_connection()) as conn, conn.cursor() as cur:
        cur.execute(
            """
            WITH daily AS (
                SELECT date, SUM(starting_value) AS starting, SUM(ending_value) AS ending,
                       SUM(deposits_withdrawals) AS cash
                FROM public.delta_nav WHERE client_account_id <> %s GROUP BY date
            )
            SELECT f.date, f.return, (d.ending-d.starting-d.cash)/d.starting AS expected
            FROM public.all_fund_returns f JOIN daily d ON f.date=d.date
            WHERE d.starting > 0
              AND ABS(f.return-(d.ending-d.starting-d.cash)/d.starting) > 0.005
            ORDER BY f.date DESC LIMIT 5
        """,
            (PAPER_ACCOUNT,),
        )
        mismatch_rows = cur.fetchall()
        mismatches = []
        for mismatch_date, actual, expected in mismatch_rows:
            cur.execute(
                """
                SELECT client_account_id FROM public.delta_nav
                WHERE date = %s AND client_account_id = ANY(%s)
            """,
                (mismatch_date, list(ACTIVE_FUNDS)),
            )
            present = {row[0] for row in cur.fetchall()}
            cur.execute(
                """
                SELECT client_account_id FROM public.delta_nav
                WHERE date = (SELECT MAX(date) FROM public.delta_nav WHERE date < %s)
                  AND client_account_id = ANY(%s)
            """,
                (mismatch_date, list(ACTIVE_FUNDS)),
            )
            previous = {row[0] for row in cur.fetchall()}
            mismatches.append(
                {
                    "date": str(mismatch_date),
                    "actual_return": str(actual),
                    "expected_return": str(expected),
                    "missing_funds_previously_present": [
                        ACTIVE_FUNDS[a]
                        for a in ACTIVE_FUNDS
                        if a in previous and a not in present
                    ],
                }
            )
    return {"return_mismatches_current_snapshot": mismatches}


def inspect_tables(tables):
    def data_type(column):
        if column in DATE_COLUMNS:
            return "date"
        if column in TEXT_COLUMNS:
            return "text"
        return "timestamp" if column == "trade_datetime" else "numeric"

    return {
        table: [{"name": column, "type": data_type(column)} for column in TABLES[table]]
        for table in tables
    }


def _column(name, allowed):
    if not isinstance(name, str) or name not in allowed:
        raise DiagnosticQueryError(f"Unknown or disallowed column: {_safe_name(name)}")
    return sql.Identifier(name)


def _safe_name(value):
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", value):
        return value
    return "<invalid name>"


def query_database(query, tables):
    if not isinstance(query, dict) or set(query) - {
        "table",
        "columns",
        "filters",
        "group_by",
        "aggregates",
        "having",
        "order_by",
        "limit",
    }:
        raise DiagnosticQueryError("Invalid diagnostic query")
    table = query.get("table")
    if table not in tables or table not in TABLES:
        raise DiagnosticQueryError(f"Unknown or disallowed table: {_safe_name(table)}")
    allowed = TABLES[table]
    columns, groups = query.get("columns", []), query.get("group_by", [])
    aggregates, filters, having, order_by = (
        query.get("aggregates", []),
        query.get("filters", []),
        query.get("having", []),
        query.get("order_by", []),
    )
    if not all(
        isinstance(x, list) and len(x) <= 10
        for x in (columns, groups, aggregates, filters, having, order_by)
    ):
        raise DiagnosticQueryError("Query lists must contain at most ten items")
    if not columns and not aggregates:
        raise DiagnosticQueryError("Select at least one column or aggregate")
    if aggregates and set(columns) != set(groups):
        raise DiagnosticQueryError(
            "Selected columns must match group_by when using aggregates"
        )
    if groups and not aggregates:
        raise DiagnosticQueryError("group_by requires an aggregate")
    selected = [_column(column, allowed) for column in columns]
    aliases = {}
    for item in aggregates:
        if not isinstance(item, dict) or set(item) != {"function", "column"}:
            raise DiagnosticQueryError("Each aggregate requires function and column")
        func, column = item["function"], item["column"]
        if func not in AGGREGATES:
            raise DiagnosticQueryError("Unsupported aggregate")
        expr = (
            sql.SQL("*")
            if func == "count" and column == "*"
            else _column(column, allowed)
        )
        alias = f"{func}_{'all' if column == '*' else column}"
        if alias in aliases:
            raise DiagnosticQueryError("Duplicate aggregate")
        expression = sql.SQL("{}({})").format(sql.SQL(func.upper()), expr)
        aliases[alias] = expression
        selected.append(sql.SQL("{} AS {}").format(expression, sql.Identifier(alias)))
    statement = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(selected), sql.Identifier("public", table)
    )
    values, where = [], []
    for item in filters:
        if not isinstance(item, dict) or set(item) != {"column", "operator", "value"}:
            raise DiagnosticQueryError(
                "Each filter requires column, operator and value"
            )
        if item["operator"] not in OPERATORS or not isinstance(
            item["value"], (str, int, float, bool)
        ):
            raise DiagnosticQueryError("Invalid filter")
        where.append(
            sql.SQL("{} {} %s").format(
                _column(item["column"], allowed), sql.SQL(OPERATORS[item["operator"]])
            )
        )
        values.append(item["value"])
    if where:
        statement += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(where)
    if groups:
        statement += sql.SQL(" GROUP BY ") + sql.SQL(", ").join(
            _column(col, allowed) for col in groups
        )
    if having:
        conditions = []
        for item in having:
            if not isinstance(item, dict) or set(item) != {
                "aggregate",
                "operator",
                "value",
            }:
                raise DiagnosticQueryError(
                    "Each having condition requires aggregate, operator and value"
                )
            if (
                item["aggregate"] not in aliases
                or item["operator"] not in OPERATORS
                or not isinstance(item["value"], (str, int, float, bool))
            ):
                raise DiagnosticQueryError("Invalid having condition")
            conditions.append(
                sql.SQL("{} {} %s").format(
                    aliases[item["aggregate"]], sql.SQL(OPERATORS[item["operator"]])
                )
            )
            values.append(item["value"])
        statement += sql.SQL(" HAVING ") + sql.SQL(" AND ").join(conditions)
    if order_by:
        orders = []
        for item in order_by:
            if (
                not isinstance(item, dict)
                or set(item) != {"column", "direction"}
                or item["direction"] not in ("asc", "desc")
            ):
                raise DiagnosticQueryError("Invalid ordering")
            if item["column"] not in columns + list(aliases):
                raise DiagnosticQueryError(
                    "Order by a selected column or aggregate alias"
                )
            orders.append(
                sql.SQL("{} {}").format(
                    sql.Identifier(item["column"]), sql.SQL(item["direction"].upper())
                )
            )
        statement += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(orders)
    limit = query.get("limit")
    if limit is not None:
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= 1000
        ):
            raise DiagnosticQueryError("Limit must be an integer from 1 to 1000")
        statement += sql.SQL(" LIMIT %s")
        values.append(limit)
    with closing(_connection()) as conn:
        with conn.cursor(name="failure_diagnostic_query") as cur:
            deadline = time.monotonic() + 5
            cur.execute(statement, values)
            rows = []
            while True:
                if time.monotonic() >= deadline:
                    raise DiagnosticQueryError(
                        "Query took too long; use more selective filters"
                    )
                row = cur.fetchone()
                if row is None:
                    break
                rows.append(dict(zip([col.name for col in cur.description], row)))
                encoded = json.dumps({"rows": rows}, default=str, ensure_ascii=True)
                if len(encoded.encode("utf-8")) > MAX_RESULT_BYTES:
                    raise DiagnosticQueryError(
                        "Query result is too large; add filters or select fewer fields"
                    )
    return json.loads(json.dumps({"rows": rows}, default=str, ensure_ascii=True))
