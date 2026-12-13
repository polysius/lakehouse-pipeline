# lakehouse-pipeline

Batch data platform over NYC TLC yellow taxi trip records, with bronze, silver and gold layers, data quality checks and a dashboard.

## Results at a glance

- 41,169,720 NYC yellow taxi rows ingested for 2024-01 to 2024-12, 12 months loaded in about 61 seconds.
- 1,481,846 rows (3.6%) rejected by named data-quality rules.
- A planted bad batch (2024-04) failed 4 of 10 checks (175,148 rows) and raised the alert.
- dbt star schema with 36 passing build steps and 24 tests. The monthly load is an Airflow DAG, run with `airflow dags test`.
- Limits: the dashboard screenshot is still pending, and the Docker Compose stack has not been started.

Details and caveats are in RESULTS.md.

## Decisions

Dataset: NYC TLC trip records, yellow taxi, monthly parquet files.
Compute: Databricks Free Edition (PySpark, Delta).
Storage: Databricks Unity Catalog volumes.
Orchestration: Apache Airflow in Docker, run in WSL2 or on the homelab.

PySpark and pyarrow do not install on native ARM64 Windows, so run Python inside WSL2.

## Status

| Milestone | State |
|-----------|-------|
| M1 Ingestion (bronze) | done |
| M2 Transformation (silver) | done |
| M3 Modelling (gold, dbt) | done |
| M4 Data quality | done |
| M5 Serving and BI | done, dashboard screenshot pending |
| M6 Tie-in with the text-to-SQL agent | done |

## M1: bronze ingestion

```
TLC CloudFront  ->  HttpDownloader  ->  load_month  ->  Storage (volume or local)
                                            |
                                            +-> manifest JSON (rows, sha256, size)
```

`load_month` downloads one month, records its row count and SHA-256, uploads the file to
`tlc/<dataset>/year=YYYY/month=MM/`, and writes a manifest to `_manifests/` last.
A month counts as loaded only when both the data file and the manifest exist, so a crash between
the two steps is redone on the next run. The data path depends only on dataset and month, so a
redo overwrites the file and never duplicates it.

The Airflow DAG `tlc_pipeline` runs once per month with `catchup=True` and one active run at a
time. The TLC publishes about two months late. A run for an unpublished month retries every six
hours, five times, then fails. Clear the failed run in Airflow once the file is published.

### Run it

```
make install
make test
make backfill START=2024-01 END=2024-12 DATA_DIR=$HOME/lakehouse-data
```

Airflow, with a `docker/.env` that sets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`:

```
make airflow-up
```

Then open http://localhost:8080 (user and password `admin`) and unpause `tlc_pipeline`.

## M2: silver

```
bronze parquet -> standardise -> flag_rejects -> split -> deduplicate -> labels and zones -> Delta
                                                    |
                                                    +-> silver_trips_rejected (with reject_reason)
```

`lakehouse.silver.job` reads one bronze month at a time on Databricks serverless, through
Databricks Connect. It renames columns to snake_case, casts every column to one type, labels each
bad row with the first quality rule it breaks, removes duplicates on a natural key, and joins the
taxi zone lookup. Good rows go to `workspace.lakehouse.silver_trips`, partitioned by pickup date.
Rejected rows keep their reason in `silver_trips_rejected`. Each
month is written with `replaceWhere`, so a rerun replaces that month and never duplicates it.
Row counts per month land in `silver_run_log`.

The quality rules, column types and lookup labels live in `lakehouse/silver/rules.py` as plain
data. Results, including the layout benchmark, are in RESULTS.md.

```
pip install -e ".[spark]"        # Databricks Connect, not plain pyspark
python -m lakehouse.ingest --start 2024-01 --end 2024-12 --storage databricks     --root /Volumes/workspace/lakehouse/bronze
python -m lakehouse.silver.job --start 2024-01 --end 2024-12
python scripts/benchmark_layout.py --build
```

The Spark tests need `DATABRICKS_HOST` and `DATABRICKS_TOKEN` and skip without them.

## M3: gold, dbt

A dbt project in `dbt/` builds a star schema in `workspace.gold` on the Databricks serverless SQL
warehouse, using `dbt-databricks`.

```
silver_trips -> stg_trips -> fct_trips          (incremental, merge on trip_key)
taxi_zones   -> stg_zones -> dim_zone
payment_types, rate_codes, vendors (seeds) -> dim_payment_type, dim_rate_code, dim_vendor
dim_date                                       (generated calendar)
```

![dbt lineage graph](docs/lineage.png)

`fct_trips` has one row per trip, with foreign keys to the five dimensions and the trip measures.
The silver data has no trip id, so `trip_key` is a hash of the fields the silver job deduplicates
on. The fact table loads incrementally with a merge on that key and reloads the last 31 days on
each run, because the silver job replaces whole months. To merge an older month that silver rebuilt, pass
`--vars '{reload_from: "2024-03-01"}'`. The merge never deletes, so after a rule change that
removes trips from silver, run `dbt build --full-refresh -s fct_trips`. The date dimension covers
2024 to 2026 and its range is set by `calendar_start` and `calendar_end` in `dbt_project.yml`.
The model uses liquid clustering on pickup
date and pickup zone. Trips with no rate code map to the dictionary's Unknown code.

The lineage graph shows data flow only. The links from the fact table to each dimension are
checked by `relationships` tests in `dbt/models/marts/marts.yml`.

```
pip install "dbt-databricks>=1.9,<2"      # use a separate virtual environment
cd dbt
dbt build --profiles-dir .                # seeds, models and tests
dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .
```

dbt reads `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_HTTP_PATH` from the environment.

## M4: data quality

Quality is checked at three points.

Row level, in the silver job: each bad row gets a `reject_reason` and goes to
`silver_trips_rejected`. This is the row quarantine, and it keeps every rejected row with its reason.

Batch level, before silver is published: a Great Expectations gate checks one month at a time.
It checks that timestamps are present, pickups fall inside the month, distance, fare and zone ids
stay in range, payment types are known codes, the row count is near the recent median of months
that passed, and the data reaches within three days of both ends of the month. Each value check
allows a small share of bad rows, because the source always has some, and fails only when too many
are bad. The limits are plain data in `lakehouse/quality/thresholds.py`.

A batch that fails is not published. Its rows are held in `quarantine_trips` with the failed
checks, the verdict is recorded in `quality_runs`, and the Airflow task fails without retries. The
task log carries the alert text and an `on_failure_callback` logs a second alert line. A later
batch that passes clears that month from quarantine.

Model level, in dbt: `unique`, `not_null`, `relationships` and `accepted_values` tests, plus two
singular tests that no trip has a non-positive amount or a dropoff before its pickup.

The Airflow DAG is `tlc_pipeline`. It loads a month into bronze, then builds silver through the
gate. Airflow names a run by the start of its data interval, so the run for April has a logical
date of April 1 and starts on May 1.

### Planted bad batch

`scripts/demo_bad_batch.py` builds a sandbox schema, `workspace.lakehouse_demo`, loads three good
months, and then replaces April with a truncated, corrupted file: 5% of the rows, a fifth with
negative fares, some with stray dates and unknown payment codes. Running the DAG for April
produced this alert, saved in `docs/planted-batch-alert.txt`:

```
QUALITY ALERT: batch 2024-04 failed 4 of 10 checks (175,148 rows).
  FAILED pickup_datetime is inside the month: 23.92% of rows fail
  FAILED fare_amount is within 0 to 500: 21.41% of rows fail
  FAILED payment_type is a known code: 31.51% of rows fail
  FAILED row count is within 1,954,891 to 4,060,160: observed 175,148
The batch was not published. Its rows are held in workspace.lakehouse_demo.quarantine_trips for review.
```

The 175,148 rows sit in `quarantine_trips`, and the sandbox `silver_trips` holds only the three
good months. To rerun it:

```
python scripts/demo_bad_batch.py setup
python scripts/demo_bad_batch.py plant
SILVER_SCHEMA=workspace.lakehouse_demo BRONZE_VOLUME_ROOT=/Volumes/workspace/lakehouse_demo/bronze     airflow dags test tlc_pipeline 2024-05-01 --mark-success-pattern load_bronze
python scripts/demo_bad_batch.py report
```

## M5: serving and BI

The gold tables are served by the Databricks serverless SQL warehouse. Five dbt models in
`dbt/models/marts/metrics/` pre-aggregate the fact table into one small table per business metric,
so a dashboard reads a few hundred rows instead of 40 million. A singular test checks that the
daily, borough and hourly trip totals equal the row count of `fct_trips`.

The SQL behind each metric, with dbt references replaced by table names:

### Daily trips and revenue

```sql
-- Metric 1: demand and revenue trend. One row per day.
select
    pickup_date,
    count(*) as trips,
    round(sum(total_amount), 2) as revenue,
    round(avg(fare_amount), 2) as avg_fare,
    round(avg(trip_distance), 2) as avg_distance_miles
from workspace.gold.fct_trips
group by pickup_date
```

### Revenue by borough

```sql
-- Metric 2: revenue by pickup borough. One row per month and borough.
select
    date_trunc('month', trips.pickup_date) as month,
    zones.borough,
    count(*) as trips,
    round(sum(trips.total_amount), 2) as revenue
from workspace.gold.fct_trips as trips
inner join workspace.gold.dim_zone as zones on trips.pu_location_id = zones.zone_id
group by 1, 2
```

### Tip rate by payment type

```sql
-- Metric 3: tip rate by payment type. Tip as a share of the metered fare.
-- Cash tips are not recorded in the data, so cash trips show a rate near zero.
select
    payment.payment_type_name,
    count(*) as trips,
    round(avg(trips.tip_amount / nullif(trips.fare_amount, 0)), 4) as avg_tip_rate
from workspace.gold.fct_trips as trips
inner join workspace.gold.dim_payment_type as payment on trips.payment_type_id = payment.payment_type_id
group by payment.payment_type_name
```

### Demand by weekday and hour

```sql
-- Metric 4: when demand peaks. One row per weekday and pickup hour.
select
    dates.day_of_week,
    dates.day_name,
    hour(trips.pickup_datetime) as pickup_hour,
    count(*) as trips
from workspace.gold.fct_trips as trips
inner join workspace.gold.dim_date as dates on trips.pickup_date = dates.date_day
group by 1, 2, 3
```

### Top 15 pickup zones

```sql
-- Metric 5: the 15 pickup zones with the most revenue.
select
    zones.zone,
    zones.borough,
    count(*) as trips,
    round(sum(trips.total_amount), 2) as revenue,
    round(avg(trips.total_amount), 2) as avg_total
from workspace.gold.fct_trips as trips
inner join workspace.gold.dim_zone as zones on trips.pu_location_id = zones.zone_id
group by zones.zone, zones.borough
order by revenue desc
limit 15
```

### Tableau workbook

`scripts/make_tableau.py` writes `tableau/lakehouse.twb`, with one worksheet per metric table. It
was written without Tableau available, so it has not been opened in Tableau and may need small
fixes. The committed file has a placeholder host. To point it at your workspace:

```
set -a; . docker/.env; set +a
python scripts/make_tableau.py --local      # writes tableau/local/lakehouse.twb, gitignored
```

Open that file in Tableau, enter the access token when asked, then drag the five sheets onto a
dashboard. The dashboard screenshot is not in the repository yet.

## M6: tie-in with the text-to-SQL agent

The gold tables are a second database for the [nl-analytics-agent](https://github.com/polysius/nl-analytics-agent)
text-to-SQL agent. `scripts/export_gold.py` writes the five metric tables and five dimensions to CSV
(about 2,000 rows), and the agent repo loads them into its own Postgres as the `taxi` database. The
39.7 million row fact table is not exported, so the agent answers from the pre-aggregated metrics.

```
python scripts/export_gold.py --out data/gold_export       # needs the Databricks variables
```

The copy is a snapshot. A live connection would need a Databricks credential limited to SELECT on
`workspace.gold`, because the agent depends on a read-only database role and the personal access
token of a Free Edition workspace can write.

On 18 hand-checked questions the agent answered 17 correctly, with Sonnet and one run. The
question set, the single miss and the method are in RESULTS.md and in the agent repo.

## Layout

```
src/lakehouse/ingest/   download, storage backends, idempotent loader, zone lookup, CLI
src/lakehouse/silver/   row rules, transformations, silver job
src/lakehouse/quality/  Great Expectations batch gate, quarantine step, alert text
dbt/                    dbt project: staging, star schema, seeds, tests
tableau/                Tableau workbook with a placeholder host
docs/                   images for this README
scripts/                layout benchmark, bad batch demo, workbook generator, gold export
dags/                   Airflow DAGs
docker/                 Airflow image and compose file
tests/                  pytest
```

## Limitations

The layout benchmark shows no measurable difference between layouts at this data size. See RESULTS.md.
The DAG has run under Airflow only through `airflow dags test` in a WSL virtual environment, with
the real Databricks workspace behind it. The Docker Compose stack has not been started, because
Docker is not reachable from WSL on this machine. Airflow's constraint file pins an older
`grpcio-status` than Databricks Connect needs, so the image installs the project without the
constraint. `pip check` then reports that `opentelemetry-proto` wants an older protobuf. That
package only serves Airflow metrics.
The quality gate loads one month into pandas, which takes about 45 seconds a month on top of the
silver job. Alerts are a failed task and a log line. No email or chat message is sent.
