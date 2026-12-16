# Event settlement pipeline for Harbor Lights Arena

[![Settlement integration](https://github.com/agammann/venue-airflow-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/agammann/venue-airflow-pipeline/actions/workflows/ci.yml)

**What happens if the second payout is wrong by one cent?** The box office resends two corrected settlements. PostgreSQL accepts the first change, then rejects the second. The [Airflow DAG](dags/venue.py) rolls back both writes. Finance still sees the last complete batch.

The [sample file](settlements.csv) covers two fictional shows. Their combined net payout is **$19,730.00**. All amounts below are integer USD cents.

| Event | Show date | Gross | Fees | Net |
| --- | --- | ---: | ---: | ---: |
| HL-01 | 2026-06-01 | 1250000 | 75000 | 1175000 |
| HL-02 | 2026-06-02 | 840000 | 42000 | 798000 |
| Total | | 2090000 | 117000 | 1973000 |

## Run with Docker Compose

Start Docker with Linux containers and Compose v2. The first run downloads the Apache Airflow 3.2.2 and PostgreSQL 16 images. No local Python or PostgreSQL installation is required.

If you prefer a [ZIP download](https://github.com/agammann/venue-airflow-pipeline/archive/refs/heads/main.zip), extract it and open a terminal in the folder containing this README. To get the same files with Git, run the following commands.

```sh
git clone https://github.com/agammann/venue-airflow-pipeline.git
cd venue-airflow-pipeline
```

In Bash or PowerShell, load the file and read the two committed rows.

```sh
docker compose run --rm airflow
docker compose exec -T db psql -U postgres --csv -c 'SELECT * FROM settlements ORDER BY event_id'
```

Look for `Harbor Lights Arena committed events=2 net_cents=1973000` in the Airflow logs. The query should return the same header and rows as [settlements.csv](settlements.csv). The Airflow container exits after each command. The database keeps running.

Next, run the rollback and replay checks against that same database.

```sh
docker compose run --rm airflow bash -ec 'airflow db migrate && python integration.py'
```

Expect a test ending in `OK`. The test deliberately submits invalid batches, so PostgreSQL can log a `net_matches` violation during a successful test. If the run fails, inspect `docker compose logs db` before cleanup.

When finished, run `docker compose down -v` in this directory to remove the demo containers and their database volume. The [Compose configuration](compose.yaml) uses an internal network with no published ports. PostgreSQL trusts clients on that network. Use disposable data only.

## How the two tasks work

1. **Extract** checks the exact CSV header, field count, calendar dates in `YYYY-MM-DD` format and nonnegative integer amounts. A timestamp like `2026-06-02 18:30:00` fails before any database writes. The task passes valid rows to the next task through XCom.
2. **Settle** inserts or updates rows by event ID in one PostgreSQL transaction. The database enforces `net_cents = gross_cents - fees_cents`. Before committing, the task verifies that the two expected shows and dates occur exactly once. A transaction error rolls back every pending change. The task allows one retry.

## What the integration test proves

[The test](integration.py) runs the actual DAG and reads PostgreSQL through a fresh connection after each run.

| Input | Expected outcome |
| --- | --- |
| Original file | Both stored rows match the expected values in every column. |
| Cut the first fee by 100 cents and overstate the second payout by one cent | The first change appears in the task log as pending. The database rejects the second, and both original rows survive. |
| Replay the original file | Two payouts remain, with no change to the total. |
| Duplicate event, extra field, timestamp or invalid date | The load fails and the stored rows stay unchanged. |
| Valid 100-cent fee correction | Only the first payout changes. Reloading the original file restores the original amounts. |

## Optional Python setup without Docker

This alternative follows the Python CI job. Use Bash on Linux or WSL, Python 3.11, uv 0.13.9 and a **separate disposable PostgreSQL 16 database**. The test creates and updates a table named `settlements`. Use an empty database where your local user can create tables. The example assumes a database named `venue_demo` with local socket access.

The dependency cutoff keeps Airflow’s API dependencies near the versions used for this demo.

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

Both paths use `dag.test` with a fresh UTC logical date and SQLite for Airflow metadata. PostgreSQL stores the payouts. This exercises task dependencies without a scheduler or distributed workers. The calendar is fixed to two shows. A later file can replace an earlier correction, so this demo assumes files arrive in order.

## Related examples

The [venue warehouse](https://github.com/agammann/venue-data-warehouse) reconciles revenue by sales channel. The [customer matching example](https://github.com/agammann/venue-identity-resolution) checks which guest records can be linked to a loyalty member. Each example has its own synthetic inputs.
