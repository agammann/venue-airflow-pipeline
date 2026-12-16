# Event settlement pipeline for Harbor Lights Arena

[![Settlement integration](https://github.com/agammann/venue-airflow-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/agammann/venue-airflow-pipeline/actions/workflows/ci.yml)

**What happens if the second payout is wrong by one cent?** The box office resends two corrected settlements. PostgreSQL accepts the first change, then rejects the second. The [Airflow DAG](dags/venue.py) rolls back both so finance still sees the last complete batch.

The [synthetic file](settlements.csv) covers two shows. Each has one current payout in PostgreSQL 16. Net payouts total **$19,730.00**. The table below uses integer USD cents.

| Event | Show date | Gross | Fees | Net |
| --- | --- | ---: | ---: | ---: |
| HL-01 | 2026-06-01 | 1250000 | 75000 | 1175000 |
| HL-02 | 2026-06-02 | 840000 | 42000 | 798000 |
| Total | | 2090000 | 117000 | 1973000 |

## Run with Docker Compose v2

Install Docker with Compose v2. The first run downloads the PostgreSQL and Apache Airflow 3.2.2 images. Use a fresh checkout or the extracted ZIP. Each Airflow container runs once and exits. The database stays up between runs.

```sh
git clone https://github.com/agammann/venue-airflow-pipeline.git
cd venue-airflow-pipeline
docker compose run --rm airflow
docker compose exec db psql -U postgres -c 'SELECT * FROM settlements ORDER BY event_id'
docker compose run --rm airflow bash -ec 'airflow db migrate && python integration.py'
```

Look for `Harbor Lights Arena committed events=2 net_cents=1973000`,
the two rows above and a test ending in `OK`. The [Compose setup](compose.yaml) uses an internal network with no published ports. PostgreSQL trusts clients on that network. Use only the disposable demo database. When finished, `docker compose down -v` removes the demo containers and database volume.

## How it works

- `extract` checks the CSV header, field count and integer amounts, then passes the records through
  XCom to `settle`. The latter upserts by event ID in a single transaction.
  PostgreSQL rejects negative amounts and enforces gross minus fees equals net.
  Before commit, a query matches the submitted IDs against the fixed show
  calendar. Two matches and two input rows rule out missing or duplicate shows.
- A task failure rolls back all pending writes. One retry handles short
  interruptions. Replaying a committed file replaces values without adding
  payouts. Task logs distinguish pending values from the committed total.

## What the integration test proves

[The test](integration.py) runs the actual DAG and reads PostgreSQL through a fresh connection after each run.

1. Load the two shows and compare every column with the expected amounts.
2. Lower the first fee by $1 and overstate the second payout by $0.01. Check the pending first write and the failing `net_matches` constraint. Both original rows must survive.
3. Replay the original batch. Neither payout may be duplicated.
4. Reject a duplicate event and an extra CSV field without changing the stored rows.
5. Accept a valid $1 correction, verify the updated payout, then reload the original batch.

The test captures the expected failures internally. Seeing `OK` means those failures were detected and the final rows matched.

## Run like CI

Use Python 3.11, uv 0.13.9 and an empty disposable PostgreSQL database where the
current user can create tables. The example uses local socket authentication
and an existing database named `venue_demo`. The uv cutoff keeps Airflow's
API dependencies near the tested release.

```sh
uv venv --python 3.11
. .venv/bin/activate
uv pip install --exclude-newer 2026-06-02 -r requirements.txt
export VENUE_DSN=dbname=venue_demo
export AIRFLOW_HOME="$(mktemp -d)" AIRFLOW__CORE__LOAD_EXAMPLES=false
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
airflow db migrate
python integration.py
```

Both paths use `dag.test` with a fresh UTC logical date and local SQLite
metadata. Show dates come from the file. This exercises task dependencies
without a scheduler or distributed workers. The fixed calendar, tiny XCom
payload and last-write-wins updates suit this demo. There is no revision
history or protection against an older correction arriving late.

## Related examples

The [venue warehouse](https://github.com/agammann/venue-data-warehouse) reconciles revenue by sales channel. The [customer matching example](https://github.com/agammann/venue-identity-resolution) checks which guest records can be linked to a loyalty member. Each example has its own synthetic inputs.
