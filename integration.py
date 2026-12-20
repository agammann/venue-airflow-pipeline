import csv
import os
import shutil
import subprocess
import sys
import unittest
from contextlib import closing
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn

ROOT = Path(__file__).resolve().parent
SOURCE = Path("data/merchandise.csv")
DAG = Path("dags/venue.py")
HEADER = ("event_id", "event_date", "gross_cents", "fees_cents", "net_cents")
VIEW = ("event_date", "event_name", "gross_usd", "net_usd", "arena_usd",
        "tender_delta_usd", "net_delta_usd")


def write_csv(path, header, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def report():
    with (ROOT / SOURCE).open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = tuple(next(reader))
        rows = []
        for day, name, *fields in reader:
            amounts = [int(v) if v else None for v in fields[:7]]
            seller, arena = (int(v) if v else None for v in fields[8:])
            rows.append((date.fromisoformat(day), name, *amounts, fields[7], seller, arena))
    return header, rows


def reconcile(row):
    day, name, cash, card, gross, tax, fee, security, net, _, _, arena = row
    tender = None if gross is None else (cash or 0) + (card or 0) - gross
    delta = None if gross is None or net is None else gross - sum(
        v or 0 for v in (tax, fee, security)
    ) - net
    return day, name, gross, net, arena, tender, delta


class VenueTest(unittest.TestCase):
    def setUp(self):
        dsn = os.environ["VENUE_DSN"]
        schema = "venue_test_" + uuid4().hex
        admin = psycopg2.connect(dsn)
        self.addCleanup(admin.close)
        admin.autocommit = True
        cur = admin.cursor()
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        self.addCleanup(cur.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
        self.dsn = make_dsn(dsn, options=f"-csearch_path={schema}")
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def run_dag(self, source=None, error=None, root=ROOT, corrections=False):
        env = dict(os.environ, VENUE_DSN=self.dsn, AIRFLOW__CORE__DAGS_FOLDER=str(root / "dags"))
        env.pop("ALLOW_CORRECTIONS", None)
        if corrections:
            env["ALLOW_CORRECTIONS"] = "1"
        if source is None:
            env.pop("SETTLEMENTS", None)
        else:
            env["SETTLEMENTS"] = str(source)
        result = subprocess.run(
            [sys.executable, str(DAG)], cwd=root, env=env, timeout=120,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        self.assertEqual(result.returncode, 1 if error else 0, result.stdout)
        if error:
            self.assertIn(error, result.stdout)
        for marker in ("Professional Bull Riding", "Eric Church", "1136000", "8517701",
                       "Failing row contains"):
            self.assertFalse(marker in result.stdout, "Row data in task logs")

    def check_table(self, table, header, expected):
        with closing(psycopg2.connect(self.dsn)) as db, db.cursor() as cur:
            cur.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(table)))
            self.assertEqual(tuple(col.name for col in cur.description), header)
            self.assertTrue(sorted(cur.fetchall()) == sorted(expected), f"Unexpected {table} rows")

    def check_report(self, header, rows):
        self.check_table("merchandise", header, rows)
        self.check_table("merchandise_reconciliation", VIEW, [reconcile(r) for r in rows])

    def test_merchandise(self):
        header, rows = report()
        self.assertEqual(len(rows), 26)
        for _ in range(2):
            self.run_dag()
            self.check_report(header, rows)

        # Run an unchanged copy of the DAG against a temporary one-event report.
        (self.tmp / "dags").mkdir()
        (self.tmp / "data").mkdir()
        shutil.copyfile(ROOT / DAG, self.tmp / DAG)
        changed = (*rows[0][:-1], rows[0][-1] + 1)
        write_csv(self.tmp / SOURCE, header, [changed])
        self.run_dag(root=self.tmp)
        self.check_report(header, [changed, *rows[1:]])

    def test_settlements(self):
        _, rows = report()
        baseline = []
        for day, name, _, _, gross, tax, fee, security, net, *_ in rows:
            if name in ("Professional Bull Riding", "Eric Church"):
                deductions = (tax or 0) + (fee or 0) + (security or 0)
                self.assertEqual(gross - deductions, net)
                baseline.append((name, day, gross * 100, deductions * 100, net * 100))
        first, second = baseline
        path = self.tmp / "input.csv"

        def check(batch, error=None, expected=baseline, corrections=False):
            write_csv(path, HEADER, batch)
            self.run_dag(path, error, corrections=corrections)
            self.check_table("settlements", HEADER, expected)

        check(baseline)
        changed = (*first[:3], first[3] - 100, first[4] + 100)
        wrong = (*second[:4], second[4] + 1)
        check([changed, wrong], "Settlement violates net_matches", corrections=True)
        check(baseline)
        for invalid, reason in [
            (first, "Duplicate event"),
            ((*second, ""), "Wrong field count"),
            (second[:-1], "Wrong field count"),
            ((" " + second[0], *second[1:]), "Invalid event_id"),
            ((second[0], "2015-02-30", *second[2:]), "Invalid event_date"),
            ((second[0], f"{second[1]} 18:30:00", *second[2:]), "Invalid event_date"),
            ((*second[:2], 2**63, *second[3:]), "Invalid gross_cents"),
        ]:
            check([changed, invalid], reason)
        check([], "Empty batch")
        path.write_bytes(b"")
        self.run_dag(path, "Unexpected CSV header")
        self.run_dag("", "Blank SETTLEMENTS path")
        self.run_dag(self.tmp / "missing.csv", "Cannot read input file")
        self.check_table("settlements", HEADER, baseline)
        corrected = [changed, second]
        check([changed], expected=corrected, corrections=True)
        check([("new", *first[1:]), *baseline], "Settlement differs", expected=corrected)
        check(baseline, corrections=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
