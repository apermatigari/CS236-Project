# WebUI

A lightweight Flask interface for browsing the cleaned NYC dataset, cleaned LA dataset,
or the unified PostgreSQL table. Dataset selection and every active filter are applied
in the PostgreSQL query; the application does not load a full dataset into memory.

## Run the application

From the repository root, complete the data/database setup if it has not already been run:

```bash
# Requires the source CSVs in datasets/ (or CS236_DATA_DIR pointing to them).
cd Dataset-Processing
./setup_env.sh
./run_all.sh

cd ../Database-Population
./start_postgres.sh
export JAVA_TOOL_OPTIONS="-Duser.timezone=UTC"
export TZ=UTC
PYTHON=../Dataset-Processing/.venv/bin/python ./run_all.sh
```

The timezone settings keep Spark/JDBC timestamp values consistent with the cleaned data.
`run_all.sh` recreates the PostgreSQL tables, so it replaces any existing table contents.

Then install the WebUI requirements and start Flask from the repository root:

```bash
cd ..
python3 -m pip install -r WebUI/requirements.txt
python3 WebUI/app.py
```

Open <http://127.0.0.1:5000>. PostgreSQL must be reachable from the host at the configured
database address. The existing `Database-Population/start_postgres.sh` publishes the
container on `localhost:5432` by default.

## Database settings

The application uses the same environment variables and defaults as the population scripts:

| Variable | Default |
|---|---|
| `PG_HOST` | `localhost` |
| `PG_PORT` | `5432` |
| `PG_DB` | `cs236` |
| `PG_USER` | `cs236` |
| `PG_PASSWORD` | `cs236` |
| `WEBUI_PORT` | `5000` |

## Features and query behavior

- Select `nyc_clean`, `la_clean`, or `unified`.
- Filter by source city, inclusive creation-date range, status, agency/owner, request
  type, standardized submission channel, and postal code. Multiple filters can be combined.
- Results are paginated in PostgreSQL with `LIMIT`/`OFFSET`, newest first (ties broken by
  `request_id` so pages never overlap). Page size is 25, 50 (default) or 100 rows. A
  `count(*)` with the same filters gives the "Showing X–Y of N" total. Paging stops at
  page 200, because deep OFFSETs get slow; narrow the date range to reach older records.
  Bad `page`/`page_size` values fall back to safe defaults.
- Dataset/table and field names come from fixed server-side allowlists. User-provided
  filter values are sent as SQL parameters.

The first version deliberately does not include insertion or other write operations.
