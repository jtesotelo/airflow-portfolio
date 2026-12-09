# airflow-portfolio

[![CI](https://github.com/jtesotelo/airflow-portfolio/actions/workflows/ci.yml/badge.svg)](https://github.com/jtesotelo/airflow-portfolio/actions/workflows/ci.yml)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Orchestration of Python ETL and machine learning (ML) pipelines with **Apache Airflow**,
running locally with Docker Compose. Business logic lives in plain, tested Python
modules (`include/`); the DAGs (`dags/`) only orchestrate it.

## Pipelines

| DAG | Schedule | What it does |
|---|---|---|
| [`etl_sales_daily`](dags/etl_sales_daily.py) | `@daily` | Extracts raw sales orders from CSV, cleans them, stops on bad data quality, aggregates daily sales per region and upserts them into a SQLite warehouse |
| *ML training pipeline* | *coming soon* | Validate data → train → evaluate → register the model only if it beats the current one |

### `etl_sales_daily`

```mermaid
flowchart LR
    A[(sales_orders.csv)] --> B[extract_orders]
    B --> C[clean_orders]
    C --> D{check_quality<br/>rejected ≤ 20%?}
    D -- yes --> E[aggregate_daily]
    D -- no --> X[fail the run]
    E --> F[load_warehouse]
    F --> G[(SQLite<br/>daily_sales)]
```

![etl_sales_daily graph view](docs/img/etl_sales_graph.png)

Highlights:

- **Separation of concerns** – the ETL logic in [`include/etl/sales.py`](include/etl/sales.py) has no Airflow dependency and is unit tested.
- **Data quality gate** – the run fails if more than 20% of the rows are invalid (duplicates, missing or negative quantities, bad prices).
- **Idempotent loads** – an upsert on `(sales_date, region)` makes re-runs and backfills safe.
- **Resilience** – automatic retries, `max_active_runs=1`, no catchup.
- **CI** – every push installs Airflow and checks that all DAGs import cleanly, plus unit tests.

## Quick start

Requirements: Docker Desktop (4 GB+ of RAM assigned).

```bash
git clone https://github.com/jtesotelo/airflow-portfolio.git
cd airflow-portfolio
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up airflow-init
docker compose up -d
```

Open <http://localhost:8080> (user `airflow`, password `airflow`), unpause
`etl_sales_daily` and trigger it. Stop everything with `docker compose down`
(add `-v` to also delete the Airflow metadata database).

## Project structure

```
airflow-portfolio/
├── dags/                  # DAG definitions (orchestration only)
├── include/
│   ├── etl/               # reusable ETL logic
│   └── ml/                # reusable ML logic
├── data/sample/           # small synthetic datasets
├── tests/                 # unit tests + DAG integrity tests
├── docs/img/              # screenshots
├── config/  plugins/      # Airflow config and plugins
├── docker-compose.yaml    # official Airflow Compose file, adapted
└── .github/workflows/     # CI
```

## Running the tests

```bash
pytest
```

Unit tests run with plain Python; the DAG integrity tests run where Airflow is
installed (they are skipped otherwise) and always run in CI.

## License

[MIT](LICENSE)
