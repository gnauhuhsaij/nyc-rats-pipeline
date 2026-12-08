# NYC Rats: do rat complaints track the weather, and the rats?

An end-to-end ELT pipeline on NYC rodent data: Python extracts from public APIs into Snowflake, dbt transforms and tests the data, Airflow runs it daily, and a Streamlit app presents the results.

**Questions**
1. Do 311 rodent complaints rise with temperature, and with what lag (0–21 days)?
2. Do the ZIP codes that complain most also fail the most Health Department rat inspections?

![App overview](docs/app_overview.png)

## Key findings

- **Complaints move with temperature** (r = 0.69 between 7-day averages), strongest at a lag of **0 days**: complaints react within the same week, not after a delay.
- **Most of that is seasonal.** After removing each calendar month's average, the correlation drops to r = 0.28: an unusually warm week matters far less than summer vs. winter.
- **Complaints only partly reflect real rats.** Across NYC ZIP codes, complaints per resident and the share of initial inspections finding rat activity are only weakly correlated (r ≈ 0.3), so some neighborhoods report much more (or less) than inspectors find.
- **Staten Island stands out:** only 5–10% of its initial inspections find rats, versus 15–35% in the other boroughs.

## Architecture

```mermaid
flowchart LR
    A[NYC 311 API] --> P[Python extract]
    B[DOHMH Rodent Inspections API] --> P
    C[Open-Meteo archive API] --> P
    P -->|MERGE| R[(Snowflake RAW)]
    S[ACS population seed] --> D
    R --> D[dbt: staging → intermediate → marts]
    D --> M[(Snowflake MARTS)]
    M --> APP[Streamlit app]
    AF[Airflow daily DAG] -.orchestrates.-> P
    AF -.orchestrates.-> D
```

## Data sources

| Source | Access | What is loaded |
|---|---|---|
| NYC 311 Service Requests (`erm2-nwe9`) | Socrata API | `complaint_type = 'Rodent'`, 2020 onward (~246k rows) |
| DOHMH Rodent Inspection (`p937-wjvj`) | Socrata API | `inspection_type = 'Initial'`, 2020 onward (~878k rows) |
| Open-Meteo historical weather | REST API, no key | Daily temperature and precipitation for Central Park |
| ACS 2023 5-year, table B01003 | Census API | Population by ZCTA for the 183 NYC ZIPs in the data (dbt seed) |

## Pipeline

**Extract & load (`extract/`)**
- One script per source, sharing `snowflake_utils.py` (connection + generic `merge_dataframe`).
- **Incremental:** each run reads the latest date already in Snowflake and pulls from a few days earlier (3 days for 311, 7 for inspections) to catch late-arriving records and status updates.
- **Monthly windows** keep every API request small. Deep `$offset` pagination on these large datasets timed out.
- Each window is written to a temporary table with `write_pandas`, then **MERGEd** on its natural key (`unique_key`; `job_id + inspection_date`; `weather_date`). Reruns are idempotent and an interrupted backfill resumes where it stopped.
- `RAW` tables keep every value as `VARCHAR` plus a `_loaded_at` timestamp; typing happens in dbt.

**Transform (`dbt/nyc_rats/`)**

| Layer | Models |
|---|---|
| staging (views) | `stg_311__rat_complaints`, `stg_dohmh__rodent_inspections`, `stg_openmeteo__weather_daily` |
| intermediate (view) | `int_complaints_daily` |
| marts (tables) | `dim_dates`, `fct_daily_complaints_weather` (incremental), `fct_zip_month` |
| seed | `zip_population` |

- `fct_daily_complaints_weather` is **incremental**: each run recomputes the last 14 days (with a 6-day buffer for the 7-day rolling average) so late weather data gets filled in.
- Failure rate = initial inspections with rat activity ÷ initial inspections. Compliance re-inspections and baiting visits are excluded to avoid double-counting.
- **Tests:** `unique`/`not_null` on keys, `dbt_utils.unique_combination_of_columns`, `accepted_values` on borough, `relationships` to `dim_dates`, a singular test that failure rate is between 0 and 1, and **source freshness** on all RAW tables. Docs and an exposure for the Streamlit app are included.

![dbt lineage](docs/lineage.png)

**Orchestrate (`airflow/`)**

`nyc_rats_pipeline` runs daily:

```
[extract_311, extract_inspections, extract_weather] → dbt_deps → dbt_source_freshness → dbt_build → verify_marts
```

`verify_marts` fails the run if the marts are more than 5 days stale or smaller than expected. The repo's `extract/` and `dbt/` folders are mounted into the Astro container (`docker-compose.override.yml`), so Airflow runs the same code as the repo.

![Airflow DAG run](docs/airflow_dags.png)

**Serve (`app/streamlit_app.py`)**

Reads only the `MARTS` schema. Four views: complaints vs. temperature (lag slider, correlation by lag, seasonality toggle), complaints vs. inspection results by ZIP (borough, inspection-count and population filters), borough trends, and pipeline notes.

## How to run

**Prerequisites:** Python 3.11, a Snowflake account with key-pair auth, Docker + Astro CLI (for Airflow), and free Socrata and Census API keys.

```bash
# 1. Environment
python -m pip install -r requirements.txt
cp .env.example .env          # fill in Snowflake, Socrata and Census values

# 2. Snowflake objects
#    run snowflake/setup.sql in a Snowflake worksheet

# 3. Extract & load (first run backfills from 2020)
python extract/extract_311.py
python extract/extract_inspections.py
python extract/extract_weather.py
python extract/build_zip_population.py   # writes the dbt seed

# 4. dbt (add an `nyc_rats` profile to ~/.dbt/profiles.yml first)
cd dbt/nyc_rats
dbt deps && dbt seed && dbt build
dbt docs generate && dbt docs serve
cd ../..

# 5. App
python -m streamlit run app/streamlit_app.py

# 6. Airflow
cp ~/rsa_key.p8 airflow/include/
cd airflow && astro dev start           # then trigger nyc_rats_pipeline
```

## Repo structure

```
extract/      Python extract & load scripts
snowflake/    Database, schema and RAW table setup
dbt/nyc_rats/ dbt project (models, tests, seed, docs)
airflow/      Astro project with the daily DAG
app/          Streamlit app
docs/         Screenshots
```

## Limitations and next steps

- Correlation is not causation; temperature is confounded with season, daylight and time spent outdoors.
- 311 measures **reporting behavior**, not rat populations.
- Initial inspections include proactive (indexing) inspections, so heavily indexed neighborhoods get more of them.
- Rodent inspections were paused from March 18 to May 12, 2020 (COVID-19).
- Population uses ZCTAs, which approximate USPS ZIP codes; 25 ZIPs without a matching ZCTA (single buildings, PO boxes) are excluded.
- One weather station (Central Park) represents the whole city.
- Changes to complaints older than the overlap window (e.g. closed weeks later) are not picked up. Using Socrata's `:updated_at` field for incremental loads would fix this.
- Source publishing lags: 311 ~1–2 days, inspections ~1–2 weeks, weather ~5 days.
