# Venue settlement pipeline

[![Settlement integration](https://github.com/agammann/venue-airflow-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/agammann/venue-airflow-pipeline/actions/workflows/ci.yml)

Load event settlements into PostgreSQL with Apache Airflow. If a payout fails the balance check, PostgreSQL rolls back the entire batch. You can [import your own CSV](#import-your-own-settlements) on the first run or explore [26 published Spokane Arena merchandise records](data/merchandise.csv). The two workflows write to separate tables.

**[Reconcile a sample payout](https://project-demos.alx21.chatgpt.site/venue-airflow-pipeline/)** · [Demo source](https://github.com/agammann/venue-airflow-pipeline/blob/main/docs/try-it.html)

## Explore the public report

**[Open the reconciliation CSV](reports/reconciliation.csv)** to see the results without installing anything. The [Spokane Public Facilities District's 2015 report](https://www.spokanepfd.org/documents/2015yer.pdf#page=26) lists merchandise sales and the amount due to the arena for each event.

| Event | Gross sales | Net sales | Due to arena | What to check |
| --- | ---: | ---: | ---: | --- |
| Eric Church, Jan 29 | $95,616 | $85,177 | $10,130 | Cash and card sales add up to $1 more than gross. |
| Shock, Apr 4 | $14,391 | $6,891 | $345 | Listed deductions leave a $7,500 gap. |
| Winter Jam Spectacular, Nov 15 | — | — | $8,690 | The district reports a buyout and leaves sales blank. |

Of the 26 entries, 15 balance on both checks, nine show a difference and two have no sales figures to compare. The event rows sum to **$150,056 due to the arena**, $2 below the printed total. The [source notes](data/README.md) show how to verify the figures and explain each calculation. The public report uses whole dollars. Your own settlement files use cents.

## Run the pipeline

Use Docker with Linux containers and Docker Compose v2. [Download the ZIP](https://github.com/agammann/venue-airflow-pipeline/archive/refs/heads/main.zip) and extract it, or clone the repository.

```sh
git clone https://github.com/agammann/venue-airflow-pipeline.git
cd venue-airflow-pipeline
```

From the project root, run the following commands in Bash or PowerShell to load the public records and check the totals.

```sh
docker compose run --rm airflow
docker compose exec -T db psql -U postgres -d venue --csv -c 'SELECT count(*) AS events, sum(arena_usd) AS due_usd FROM merchandise'
```

Expect `events=26` and `due_usd=150056`. This query lists events with discrepancies, starting with the largest net differences.

```sh
docker compose exec -T db psql -U postgres -d venue --csv -c 'SELECT * FROM merchandise_reconciliation WHERE net_delta_usd <> 0 OR tender_delta_usd <> 0 ORDER BY abs(net_delta_usd) DESC, event_date'
```

## Import your own settlements

1. Copy the [header template](templates/settlements.csv) to `imports/settlements.csv`. Git ignores files in `imports`. The Airflow container needs read access to the CSV.
2. Add one row per event from your settlement export. Keep identifiers as text, especially if they start with zero. Save as comma-delimited UTF-8 CSV without a byte order mark with the exact header below.
3. Run the import command with the file's **container path**. For a different filename, change the path after `/imports/`.

```csv
event_id,event_date,gross_cents,fees_cents,net_cents
```

Enter all three amounts as nonnegative integers in US cents, using digits only. The largest accepted value is 9,223,372,036,854,775,807.

| Field | Required value |
| --- | --- |
| `event_id` | A stable, case-sensitive identifier unique in this batch. No blank values, outer spaces or control characters. Include the venue in the ID if sources reuse identifiers. |
| `event_date` | Calendar date in `YYYY-MM-DD` format. Multiple events can share a date. |
| `gross_cents` | Gross amount in US cents. |
| `fees_cents` | Total deductions from gross, in cents. |
| `net_cents` | Actual reported net amount, in cents. It must equal gross minus deductions. |

```sh
docker compose run --rm -e SETTLEMENTS=/imports/settlements.csv airflow
docker compose exec -T db psql -U postgres -d venue --csv -c 'SELECT * FROM settlements ORDER BY event_date, event_id'
```

Replaying identical rows is safe. Omitted events remain in the table. If an existing `event_id` has a different date or amount, the entire batch rolls back. To apply verified corrections, submit just the changed events and enable updates for that run.

```sh
docker compose run --rm -e SETTLEMENTS=/imports/settlements.csv -e ALLOW_CORRECTIONS=1 airflow
```

The CSV has no revision field. With `ALLOW_CORRECTIONS=1`, an older export can overwrite newer values. Check the export order and keep the originals.

If the command fails, check the file path, header, dates, duplicate IDs and amounts. Correct the file and rerun the command. An explicitly supplied but invalid path cannot trigger the public import.

## Storage and reruns

The [Compose setup](compose.yaml) runs one Airflow container per command and keeps PostgreSQL in a named volume. PostgreSQL accepts local socket connections from the two containers without a password. It does not listen on TCP. Stop the services with `docker compose down`. To query the same database later, run `docker compose up -d db` and wait for it to be healthy. **Avoid `docker compose down -v` on a database you want to keep.** It removes the data volume.

This setup is for one trusted local operator. Keep private inputs, database credentials, logs, backups and exports off GitHub. Database logs can include rejected rows. The [DAG](dags/venue.py) passes a file fingerprint between tasks. Keep the input file stable until the run finishes. Each task reads the file into memory, so split large exports into batches that fit one worker. Validation and the database checks cover the incoming batch. They cannot detect missing events in an upstream export.

## Run against an existing PostgreSQL database

Use an empty database or a new, empty schema and a role that can create and update tables and views. If you used the previous two-show example, start with a separate database so its rows stay out of your results. Set `VENUE_DSN` locally to a connection string for that database. Do not commit it. The following setup mirrors [the Python CI job](.github/workflows/ci.yml) on Linux or WSL with Python 3.11, uv 0.13.9 and PostgreSQL 16.

```bash
uv venv --python 3.11
. .venv/bin/activate
uv pip install --exclude-newer 2026-06-02 -r requirements.txt
export AIRFLOW_HOME="$(mktemp -d)" AIRFLOW__CORE__LOAD_EXAMPLES=false
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
airflow db migrate
python dags/venue.py
```

With `SETTLEMENTS` unset, this loads the public snapshot. To import your own file, follow the [CSV instructions](#import-your-own-settlements) and run `SETTLEMENTS="$PWD/imports/settlements.csv" python dags/venue.py` in the same shell. The command runs the Airflow tasks with `dag.test()` and local metadata. It does not start a scheduler. For a managed Airflow deployment, give the workers access to the same input file and database. The DAG runs on demand.

## Verify rollback and replay

The [integration test](integration.py) runs the DAG against PostgreSQL in a temporary schema. It starts from published data and changes copies in temporary storage to test rejected batches and corrections. It requires permission to create and remove its own schema. Use a disposable database for testing.

```sh
docker compose run --rm airflow bash -ec 'airflow db migrate && python integration.py'
```

To compare merchandise amounts with event attendance and other revenue categories, see the [Spokane Arena warehouse](https://github.com/agammann/venue-data-warehouse).
