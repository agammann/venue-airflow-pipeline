import csv
import logging
import os
import re
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, task

SOURCE = Path(__file__).resolve().parents[1] / "settlements.csv"
LOG = logging.getLogger(__name__)


@task
def extract():
    with open(os.getenv("SETTLEMENTS", SOURCE), newline="", encoding="utf8") as f:
        reader = csv.DictReader(f, strict=True)
        amounts = ["gross_cents", "fees_cents", "net_cents"]
        if reader.fieldnames != ["event_id", "event_date", *amounts]:
            raise ValueError("Unexpected settlement header")
        rows = list(reader)
    for line, row in enumerate(rows, start=2):
        if None in row or not all(row.values()):
            raise ValueError(f"Incomplete or oversized settlement at row {line}")
        raw_date = row["event_date"]
        try:
            valid_date = date.fromisoformat(raw_date).isoformat() == raw_date
        except ValueError:
            valid_date = False
        if not valid_date:
            raise ValueError(f"Invalid event_date at row {line}")
        for field in amounts:
            if not re.fullmatch(r"[0-9]+", row[field]):
                raise ValueError(f"Invalid {field} at row {line}")
            row[field] = int(row[field])
    return rows


@task(retries=1, retry_delay=timedelta(seconds=1))
def settle(rows):
    import psycopg2

    with closing(psycopg2.connect(os.environ["VENUE_DSN"])) as db:
        with db, db.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS settlements (
                    event_id text PRIMARY KEY,
                    event_date date NOT NULL,
                    gross_cents bigint NOT NULL CHECK (gross_cents >= 0),
                    fees_cents bigint NOT NULL CHECK (fees_cents >= 0),
                    net_cents bigint NOT NULL CHECK (net_cents >= 0),
                    CONSTRAINT net_matches CHECK (net_cents = gross_cents - fees_cents)
                )
            """)
            for row in rows:
                cur.execute("""
                    INSERT INTO settlements (event_id, event_date, gross_cents, fees_cents, net_cents)
                    VALUES (%(event_id)s, %(event_date)s, %(gross_cents)s, %(fees_cents)s, %(net_cents)s)
                    ON CONFLICT (event_id) DO UPDATE SET
                        event_date = excluded.event_date,
                        gross_cents = excluded.gross_cents,
                        fees_cents = excluded.fees_cents,
                        net_cents = excluded.net_cents
                """, row)
                LOG.info("Pending %s net_cents=%s", row["event_id"], row["net_cents"])

            cur.execute("""
                SELECT count(*), sum(net_cents) FROM settlements
                WHERE event_id = ANY(%s) AND (event_id, event_date) IN
                    (('HL-01', DATE '2026-06-01'), ('HL-02', DATE '2026-06-02'))
            """, ([r["event_id"] for r in rows],))
            count, net = cur.fetchone()
            if count != 2 or len(rows) != count:
                raise ValueError("Expected exactly both scheduled events")
    LOG.info("Harbor Lights Arena committed events=%s net_cents=%s", count, net)


with DAG("venue_settlements", start_date=datetime(2026, 6, 1, tzinfo=UTC),
         schedule=None, catchup=False, max_active_runs=1) as dag:
    settle(extract())


if __name__ == "__main__":
    run = dag.test(logical_date=datetime.now(UTC))
    if run.state != "success":
        raise SystemExit(1)
