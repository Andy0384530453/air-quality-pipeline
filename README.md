# Air Quality Pipeline

Automated ETL pipeline that fetches air quality data from the [OpenAQ API](https://openaq.org/), cleans and normalises it, and stores the result as CSV and Parquet.

## Project structure

```
air-quality-pipeline/
├── dags/
│   └── air_quality_pipeline.py    # Apache Airflow DAG
├── src/
│   ├── config.py                  # Central configuration & constants
│   ├── ingestion/
│   │   └── fetch_data.py          # API client with retry logic
│   ├── processing/
│   │   └── clean_data.py          # Validation, flattening, cleaning
│   ├── storage/
│   │   └── save_data.py           # CSV & Parquet writers
│   └── utils/
│       └── logger.py              # Logging factory
├── data/
│   ├── raw/                       # Raw JSON dumps
│   └── processed/                 # Clean CSV & Parquet
├── logs/
│   └── pipeline.log
├── requirements.txt
└── README.md
```

## Installation

```bash
cd air-quality-pipeline

# Create a virtual environment
python -m venv .venv
source .venv/bin/activate   # Linux / macOS
# .venv\Scripts\activate    # Windows

# Install dependencies
pip install -r requirements.txt
```

## Usage

### Run manually (standalone script)

```bash
python -c "
from src.ingestion.fetch_data import fetch_raw_data, save_raw_data
from src.processing.clean_data import clean_data
from src.storage.save_data import save_data

data = fetch_raw_data()
save_raw_data(data)
df = clean_data(data)
paths = save_data(df)
print('Done:', paths)
"
```

### Run with Apache Airflow

#### Without Docker

```bash
# Initialise the metadata database
airflow db migrate

# Create an admin user
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# Start the scheduler (in a terminal)
airflow scheduler

# Start the web server (in another terminal)
airflow webserver --port 8080
```

Then open http://localhost:8080, enable the `air_quality_pipeline` DAG and trigger it manually.

#### With Docker (Airflow official docker-compose)

1. Copy the entire `air-quality-pipeline/` folder into the `./dags/` directory of your Airflow deployment.
2. Make sure `src/` is accessible by adding a volume mount or copying it inside the container.
3. Restart the Airflow services.

## Verify logs

```bash
tail -f logs/pipeline.log
```

Each run logs timestamps, record counts, execution duration, and any errors.

## Add a new data source

1. Create a new fetcher in `src/ingestion/`, e.g. `src/ingestion/fetch_eu_data.py`.
2. Extend `src/config.py` with the new API URL, params, etc.
3. Optionally adjust cleaning logic in `src/processing/clean_data.py`.
4. Wire the new task into the DAG `dags/air_quality_pipeline.py`.

## Possible improvements

- **PostgreSQL** – Replace CSV/Parquet storage with a relational database for queryability.
- **S3 / MinIO** – Store raw and processed files in object storage for scalability.
- **Grafana** – Build real-time dashboards on top of the stored data.
- **Unit tests** – Add `pytest` tests for each module (mocking the API).
- **CI/CD** – Automate linting, testing and deployment with GitHub Actions.
- **Orchestration** – Use `BashOperator` or `DockerOperator` for better isolation.
- **Schema validation** – Validate incoming data against a JSON Schema.
- **Monitoring** – Integrate with Sentry or Prometheus for error alerting.

## License

MIT
