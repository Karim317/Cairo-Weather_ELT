# Cairo Weather ELT Pipeline

An end-to-end ELT project that extracts hourly weather data for Cairo, validates and loads it into DuckDB, and uses dbt to build analytical models. The pipeline is orchestrated by Apache Airflow and packaged with Docker Compose.

## 1. Project Overview

The Cairo Weather ELT Pipeline automatically:

1. Requests hourly forecast and recent historical weather data for Cairo from Open-Meteo.
2. Validates the extracted values with Pydantic.
3. Loads the validated records into a DuckDB database.
4. Uses dbt to expose a staging view and create a daily weather summary table.
5. Runs dbt tests after the transformation step.
6. Executes the workflow from an Apache Airflow DAG.

The current workflow retrieves:

- Latitude: `30.0444`
- Longitude: `31.2357`
- Hourly temperature at 2 meters
- Relative humidity at 2 meters
- Precipitation
- Wind speed at 10 meters
- `past_days=2`
- `forecast_days=1`
- Timezone: `Africa/Cairo`

## 2. Business Objective

The project provides a structured hourly-to-daily weather dataset for Cairo that can support reporting and analysis of:

- Typical, minimum, and maximum temperature
- Average humidity
- Total precipitation
- Average wind speed
- Hourly data availability for each day

The implementation does not include dashboards, forecasting models, scheduling policies, cloud storage, or external data destinations. It is a local ELT portfolio project with a reproducible Docker-based execution environment.

## 3. Architecture Diagram

```mermaid
flowchart LR
    A[Open-Meteo Forecast API] -->|Hourly JSON| B[Python Extract & Validation]
    B -->|Pydantic models| C[DuckDB raw_weather]
    C -->|dbt source relation| D[stg_weather view]
    D -->|Aggregation| E[daily_weather_summary table]
    E --> F[DuckDB database]

    G[Apache Airflow DAG] -->|Manual trigger| H[extract_load_weather]
    H --> I[dbt run]
    I --> J[dbt test]

    K[Docker Compose] --> G
    K --> F
```

The Airflow task sequence is:

```text
extract_load_weather -> dbt_run -> dbt_test
```

## 4. Technology Stack

| Technology | Purpose in this project |
| --- | --- |
| **Python** | Runs the extraction, validation, and DuckDB loading script. |
| **Pydantic** | Defines the `WeatherRecord` schema and validates humidity, precipitation, wind speed, extra fields, and record types. |
| **Open-Meteo API** | Supplies hourly weather data for Cairo. |
| **DuckDB** | Provides a local analytical database at `data/weather.duckdb`. |
| **dbt Core** | Builds the staging view and daily aggregate table and runs data quality tests. |
| **Apache Airflow** | Orchestrates extraction/loading and dbt tasks through the `cairo_weather_pipeline` DAG. |
| **Docker and Docker Compose** | Builds the Airflow environment and mounts the DAG, source, dbt, and data directories. |

Python package versions are pinned in `requirements.txt`:

- `requests==2.32.3`
- `pydantic==2.10.3`
- `duckdb==1.1.3`
- `dbt-core==1.9.0`
- `dbt-duckdb==1.9.0`

The Docker image is based on `apache/airflow:2.10.3-python3.12`.

## 5. Data Pipeline Workflow

### Extraction

`src/extract_load.py` sends an HTTP GET request to the Open-Meteo forecast endpoint. The request uses Cairo's coordinates, the Africa/Cairo timezone, the hourly fields listed above, two past days, and one forecast day.

The HTTP response is checked with `raise_for_status()`. The script uses a 30-second request timeout.

### Validation

The hourly arrays returned by Open-Meteo are converted into `WeatherRecord` objects.

The Pydantic model:

- Requires `city`, `weather_date`, `temperature`, `humidity`, `precipitation`, and `wind_speed`
- Rejects unexpected fields through `extra="forbid"`
- Requires humidity to be between `0` and `100`
- Requires precipitation and wind speed to be non-negative
- Converts ISO timestamp strings into Python `datetime` values

Each record uses `city="Cairo"`.

### Loading

The script creates `data/weather.duckdb` if it does not exist, then creates `raw_weather` with a composite primary key on `(city, weather_date)`.

Loading is **idempotent**: the script uses:

```sql
INSERT OR REPLACE INTO raw_weather
VALUES (?, ?, ?, ?, ?, ?)
```

The `(city, weather_date)` primary key prevents a duplicate Cairo hourly record from being inserted twice. If the API returns the same city and timestamp again, `INSERT OR REPLACE` replaces that row with the newly extracted values rather than creating a duplicate. Different weather timestamps remain separate rows.

### Transformation

dbt builds two models:

- `stg_weather`: a view that selects the weather fields from `raw_weather`
- `daily_weather_summary`: a table grouped by city and calendar date

The mart calculates average, minimum, and maximum temperature, average humidity, total precipitation, average wind speed, and the number of hourly readings.

The dbt project is configured with staging views and mart tables:

| Model path | Materialization |
| --- | --- |
| `dbt_project/models/staging/stg_weather.sql` | View |
| `dbt_project/models/marts/daily_weather_summary.sql` | Table |

### Orchestration

The `cairo_weather_pipeline` DAG contains three BashOperator tasks. It has no schedule (`schedule=None`) and catchup is disabled. Airflow must therefore trigger the DAG manually.

The pipeline currently uses **manual Airflow triggering**. It does not use a cron schedule or an external trigger.

## 6. Project Folder Structure

```text
Cairo-Weather_ELT/
├── dags/
│   ├── cairo_weather_pipeline.py  # ELT orchestration DAG
│   └── hello_airflow.py            # Learning/example DAG
├── dbt_project/
│   ├── dbt_project.yml             # dbt project and materialization settings
│   ├── profiles.yml                # DuckDB connection profile
│   └── models/
│       ├── staging/
│       │   ├── stg_weather.sql
│       │   └── schema.yml
│       └── marts/
│           ├── daily_weather_summary.sql
│           └── schema.yml
├── src/
│   └── extract_load.py             # Extraction, Pydantic validation, and loading
├── data/                           # Created at runtime and contains weather.duckdb
├── Dockerfile                      # Airflow image with Python dependencies
├── docker-compose.yml              # Local Airflow service configuration
├── requirements.txt                # Python and dbt dependencies
└── README.md
```

## 7. Database Design

### `raw_weather`

Created by `src/extract_load.py`.

| Column | DuckDB type | Description |
| --- | --- | --- |
| `city` | `VARCHAR` | Cairo city name |
| `weather_date` | `TIMESTAMP` | Hourly timestamp in Africa/Cairo time |
| `temperature` | `DOUBLE` | Temperature at 2 meters |
| `humidity` | `INTEGER` | Relative humidity at 2 meters |
| `precipitation` | `DOUBLE` | Hourly precipitation |
| `wind_speed` | `DOUBLE` | Wind speed at 10 meters |

Primary key: `(city, weather_date)`

### `stg_weather`

Created as a dbt view. It exposes the six raw weather fields without additional transformations.

| Column | Source |
| --- | --- |
| `city` | `raw_weather.city` |
| `weather_date` | `raw_weather.weather_date` |
| `temperature` | `raw_weather.temperature` |
| `humidity` | `raw_weather.humidity` |
| `precipitation` | `raw_weather.precipitation` |
| `wind_speed` | `raw_weather.wind_speed` |

### `daily_weather_summary`

Created as a dbt table by grouping `stg_weather` by city and date.

| Column | Calculation |
| --- | --- |
| `city` | Grouping key |
| `weather_day` | `CAST(weather_date AS DATE)` |
| `avg_temperature` | Daily average of temperature, rounded to 2 decimals |
| `min_temperature` | Minimum daily temperature, rounded to 2 decimals |
| `max_temperature` | Maximum daily temperature, rounded to 2 decimals |
| `avg_humidity` | Daily average humidity, rounded to 2 decimals |
| `total_precipitation` | Sum of hourly precipitation, rounded to 2 decimals |
| `avg_wind_speed` | Daily average wind speed, rounded to 2 decimals |
| `hourly_readings` | Count of hourly records for the day |

## 8. Data Quality Tests

The dbt YAML configuration applies the following tests:

### `stg_weather`

- `city`: `not_null`
- `weather_date`: `not_null`, `unique`
- `temperature`: `not_null`
- `humidity`: `not_null`
- `precipitation`: `not_null`
- `wind_speed`: `not_null`

### `daily_weather_summary`

- `city`: `not_null`
- `weather_day`: `not_null`, `unique`
- `avg_temperature`: `not_null`
- `min_temperature`: `not_null`
- `max_temperature`: `not_null`
- `avg_humidity`: `not_null`
- `total_precipitation`: `not_null`
- `avg_wind_speed`: `not_null`
- `hourly_readings`: `not_null`

These tests are executed by the final `dbt_test` DAG task.

## 9. Airflow DAG Workflow

The main DAG is defined in `dags/cairo_weather_pipeline.py`.

| Property | Value |
| --- | --- |
| DAG ID | `cairo_weather_pipeline` |
| Start date | `2026-01-01` |
| Schedule | `None` |
| Catchup | Disabled |
| Executor | `SequentialExecutor` |
| Database | SQLite at `/opt/airflow/airflow.db` |

The task dependencies are:

```python
extract_load >> dbt_run >> dbt_test
```

1. `extract_load_weather` runs `python /opt/airflow/src/extract_load.py`.
2. `dbt_run` runs `dbt run --project-dir /opt/airflow/dbt_project`.
3. `dbt_test` runs `dbt test --project-dir /opt/airflow/dbt_project`.

The DAG is manually triggered through the Airflow web interface. Example DAG discovery also includes `hello_airflow`, but it is separate from the weather ELT pipeline.

## 10. Installation and Setup Instructions

### Prerequisites

- Git
- Docker
- Docker Compose

No external credentials or API keys are required by the implemented Open-Meteo request.

### Clone the repository

```bash
git clone https://github.com/Karim317/Cairo-Weather_ELT.git
cd Cairo-Weather_ELT
```

### Build and start the services

```bash
docker compose up --build -d
```

Docker Compose initializes the Airflow metadata database, creates a local admin user, starts the scheduler, and starts the web server.

The repository configuration uses these development login values:

- Username: `admin`
- Password: `admin`

Open:

```text
http://localhost:8080
```

Stop the environment with:

```bash
docker compose down
```

### Run Python locally without Docker

The project can also be run directly if Python 3.12 and the dependencies are installed.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
python src/extract_load.py
```

For direct local dbt use, set the profiles directory to the dbt project folder:

```bash
export DBT_PROFILES_DIR="$(pwd)/dbt_project"
dbt run --project-dir dbt_project
dbt test --project-dir dbt_project
```

Note: the checked-in dbt profile points to `/opt/airflow/data/weather.duckdb`, which is the container path. Direct local dbt execution requires updating `dbt_project/profiles.yml` to point to a local database path, such as `/absolute/path/to/Cairo-Weather_ELT/data/weather.duckdb`, before running dbt outside Docker.

## 11. How to Run the Pipeline

### Run through Airflow

1. Start the services:

   ```bash
   docker compose up --build -d
   ```

2. Open `http://localhost:8080`.
3. Sign in with `admin` / `admin`.
4. Enable `cairo_weather_pipeline`.
5. Trigger the DAG manually.
6. Open the DAG graph or graph view and confirm:

   ```text
   extract_load_weather -> dbt_run -> dbt_test
   ```

The task will fail if the Open-Meteo API request fails or if dbt validation detects an issue.

### Run the extract/load step inside Docker

```bash
docker compose exec airflow python /opt/airflow/src/extract_load.py
```

### Run dbt inside Docker

```bash
docker compose exec airflow dbt run --project-dir /opt/airflow/dbt_project
docker compose exec airflow dbt test --project-dir /opt/airflow/dbt_project
```

### View Airflow logs

```bash
docker compose logs -f airflow
```

## 12. Sample Output

The extract/load script prints a confirmation similar to:

```text
Starting Cairo Weather ELT...
Successfully loaded 72 weather records.
DuckDB database: /opt/airflow/data/weather.duckdb
```

The number of records and database path can vary based on the API response and execution environment. The example reports a 72-hour response because the project requests two past days and one forecast day; Open-Meteo should ultimately determine the exact response shape.

An hourly `raw_weather` row has this shape:

| city | weather_date | temperature | humidity | precipitation | wind_speed |
| --- | --- | --- | --- | --- | --- |
| Cairo | `<hourly timestamp>` | `<temperature value>` | `<humidity value>` | `<precipitation value>` | `<wind speed value>` |

A `daily_weather_summary` row has this shape:

| city | weather_day | avg_temperature | min_temperature | max_temperature | avg_humidity | total_precipitation | avg_wind_speed | hourly_readings |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Cairo | `<calendar date>` | `<rounded average>` | `<rounded minimum>` | `<rounded maximum>` | `<rounded average>` | `<rounded sum>` | `<rounded average>` | `<reading count>` |

To inspect the DuckDB database locally, open a Python shell:

```bash
python - <<'PY'
import duckdb

con = duckdb.connect("data/weather.duckdb")
print(con.execute("SELECT * FROM raw_weather LIMIT 5").fetchdf())
print(con.execute("SELECT * FROM daily_weather_summary LIMIT 5").fetchdf())
con.close()
PY
```

## 13. Key Data Engineering Concepts Demonstrated

- **ELT separation:** The Python script loads validated source data before dbt performs transformations.
- **Schema validation:** Pydantic validates field presence, types, extra fields, and numeric ranges before loading.
- **Local analytical storage:** DuckDB stores source, staging, and mart data in a single database file.
- **Composite primary key:** `(city, weather_date)` represents a unique hourly weather reading.
- **Idempotent loading:** `INSERT OR REPLACE` makes repeated runs safe for existing keys.
- **Staging views:** dbt exposes a clean `stg_weather` view over the raw table.
- **Mart aggregation:** dbt produces a table with daily weather statistics.
- **Data quality tests:** dbt tests enforce not-null and uniqueness constraints on implemented models.
- **Workflow orchestration:** Airflow defines and executes the extraction, dbt transformation, and test sequence.
- **Environment reproducibility:** Docker and Docker Compose package the Airflow and Python runtime.
- **Manual operational control:** The DAG is triggered directly through the Airflow UI instead of a schedule.
