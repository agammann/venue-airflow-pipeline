import csv
import hashlib
import io
import os
import re
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, task

SOURCE = Path(__file__).resolve().parents[1] / "data" / "merchandise.csv"
MERCHANDISE = (
    "event_date", "event_name", "cash_usd", "card_usd", "gross_usd", "tax_usd",
    "card_fee_usd", "security_usd", "net_usd", "terms", "seller_usd", "arena_usd",
)
SETTLEMENTS = ("event_id", "event_date", "gross_cents", "fees_cents", "net_cents")

REPORT_SQL = """
    CREATE TABLE IF NOT EXISTS merchandise (
        event_date date, event_name text,
        cash_usd integer, card_usd integer, gross_usd integer, tax_usd integer,
        card_fee_usd integer, security_usd integer, net_usd integer, terms text,
        seller_usd integer, arena_usd integer,
        PRIMARY KEY (event_date, event_name)
    );
    CREATE OR REPLACE VIEW merchandise_reconciliation AS
    SELECT event_date, event_name, gross_usd, net_usd, arena_usd,
           COALESCE(cash_usd, 0)::bigint + COALESCE(card_usd, 0)
               - gross_usd AS tender_delta_usd,
           gross_usd::bigint - COALESCE(tax_usd, 0) - COALESCE(card_fee_usd, 0)
               - COALESCE(security_usd, 0) - net_usd AS net_delta_usd
    FROM merchandise
"""
SETTLEMENT_SQL = """
    CREATE TABLE IF NOT EXISTS settlements (
        event_id text PRIMARY KEY,
        event_date date NOT NULL,
        gross_cents bigint NOT NULL CHECK (gross_cents >= 0),
        fees_cents bigint NOT NULL CHECK (fees_cents >= 0),
        net_cents bigint NOT NULL CHECK (net_cents >= 0),
        CONSTRAINT net_matches CHECK (net_cents = gross_cents - fees_cents)
    )
"""


def read_source():
    path = os.environ.get("SETTLEMENTS")
    if path is not None and not path.strip():
        raise ValueError("Blank SETTLEMENTS path")
    try:
        return (SOURCE if path is None else Path(path)).read_bytes()
    except OSError:
        raise ValueError("Cannot read input file") from None


def convert(field, value, line):
    if field == "event_date":
        try:
            parsed = date.fromisoformat(value)
            if parsed.isoformat() == value:
                return parsed
        except ValueError:
            pass
    elif field in ("event_id", "event_name", "terms"):
        if value and value == value.strip() and value.isprintable():
            return value
    elif field.endswith("_usd") and value == "":
        return None
    elif re.fullmatch("[0-9]+", value):
        digits = value.lstrip("0") or "0"
        limit = 2**31 if field.endswith("_usd") else 2**63
        if len(digits) <= 19 and int(digits) < limit:
            return int(digits)
    raise ValueError(f"Invalid {field} at row {line}")


def parse(data, columns, key_size):
    rows = {}
    try:
        reader = csv.reader(io.StringIO(data.decode("utf-8"), newline=""), strict=True)
        if next(reader, None) != list(columns):
            raise ValueError("Unexpected CSV header")
        for line, values in enumerate(reader, 2):
            if len(values) != len(columns):
                raise ValueError(f"Wrong field count at row {line}")
            row = tuple(convert(k, v, line) for k, v in zip(columns, values))
            key = row[:key_size]
            if key in rows:
                raise ValueError(f"Duplicate event at row {line}")
            rows[key] = row
    except (UnicodeDecodeError, csv.Error):
        raise ValueError("Malformed UTF-8 CSV") from None
    if not rows:
        raise ValueError("Empty batch")
    return rows


def upsert(cur, table, columns, key_size, rows):
    # Identifiers come only from the two fixed layouts. Bind all input values.
    fields = ", ".join(columns)
    keys = ", ".join(columns[:key_size])
    params = ", ".join(["%s"] * len(columns))
    changes = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns[key_size:])
    protect = table == "settlements" and os.environ.get("ALLOW_CORRECTIONS") != "1"
    # Leave conflicts untouched and verify the whole batch before committing.
    action = "NOTHING" if protect else f"UPDATE SET {changes}"
    cur.executemany(f"""
        INSERT INTO {table} ({fields}) VALUES ({params})
        ON CONFLICT ({keys}) DO {action}
    """, list(rows.values()))
    cur.execute(f"SELECT {fields} FROM {table} WHERE ({keys}) IN %s", (tuple(rows),))
    if cur.rowcount != len(rows) or set(cur.fetchall()) != set(rows.values()):
        if protect:
            raise ValueError("Settlement differs from stored row. Review before setting ALLOW_CORRECTIONS=1")
        raise ValueError("Stored batch differs from input")


@task
def extract():
    return hashlib.sha256(read_source()).hexdigest()


@task(retries=1, retry_delay=timedelta(seconds=1))
def settle(digest):
    import psycopg2

    data = read_source()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Input changed after extraction")
    if "SETTLEMENTS" in os.environ:
        table, columns, key_size, ddl = "settlements", SETTLEMENTS, 1, SETTLEMENT_SQL
    else:
        table, columns, key_size, ddl = "merchandise", MERCHANDISE, 2, REPORT_SQL
    rows = parse(data, columns, key_size)
    try:
        with closing(psycopg2.connect(os.environ["VENUE_DSN"])) as db:
            with db, db.cursor() as cur:
                cur.execute(ddl)
                upsert(cur, table, columns, key_size, rows)
    except psycopg2.Error as exc:
        # PostgreSQL error details can include the entire rejected row.
        if exc.diag.constraint_name == "net_matches":
            raise ValueError("Settlement violates net_matches") from None
        raise RuntimeError("PostgreSQL load failed") from None


with DAG("venue_settlements", start_date=datetime(2026, 6, 1, tzinfo=UTC),
         schedule=None, catchup=False, max_active_runs=1) as dag:
    settle(extract())


if __name__ == "__main__":
    run = dag.test(logical_date=datetime.now(UTC))
    if run.state != "success":
        raise SystemExit(1)
