import os
from datetime import date

import psycopg
from flask import Flask, abort, render_template, request
from psycopg.rows import dict_row

app = Flask(__name__)

# Max number of rows returned in a search 
RESULT_LIMIT = 100
# Correct values for the Status and Channel
STATUSES = ("OPEN", "IN_PROGRESS", "PENDING", "CLOSED", "CANCELLED", "REFERRED", "UNKNOWN")
CHANNELS = ("PHONE", "ONLINE", "MOBILE", "OTHER", "UNKNOWN")

# what the user can query and its mappings
DATASETS = {
    "nyc_clean": {
        "label": "Cleaned New York City",
        "table": "nyc_clean",
        "columns": (
            "request_id, city, source, created_at, closed_at, status, agency, "
            "complaint_type AS request_type, channel, incident_zip AS zipcode, "
            "incident_address AS address, borough AS district"
        ),
        "agency": "agency",
        "request_type": "complaint_type",
        "zipcode": "incident_zip",
    },
    "la_clean": {
        "label": "Cleaned Los Angeles",
        "table": "la_clean",
        "columns": (
            "request_id, city, source, created_at, closed_at, status, owner AS agency, "
            "requesttype AS request_type, channel, zipcode, address, apc AS district"
        ),
        "agency": "owner",
        "request_type": "requesttype",
        "zipcode": "zipcode",
    },
    "unified": {
        "label": "Unified dataset",
        "table": "unified",
        "columns": (
            "request_id, city, source, created_at, closed_at, status, agency, "
            "request_type, channel, zipcode, address, district"
        ),
        "agency": "agency",
        "request_type": "request_type",
        "zipcode": "zipcode",
    },
}

# what the user can filter
FILTER_FIELDS = {
    "city": "city",
    "status": "status",
    "agency": "agency",
    "request_type": "request_type",
    "channel": "channel",
    "zipcode": "zipcode",
}

# get the filters from the request
def _filters_from_request():
    filters = {name: request.args.get(name, "").strip() for name in FILTER_FIELDS}
    filters["created_from"] = request.args.get("created_from", "").strip()
    filters["created_to"] = request.args.get("created_to", "").strip()
    parsed_dates = {}

    for name in ("created_from", "created_to"):
        if filters[name]:
            try:
                parsed_dates[name] = date.fromisoformat(filters[name])
            except ValueError:
                abort(400, description=f"{name.replace('_', ' ')} must be a valid date.")

    if "created_from" in parsed_dates and "created_to" in parsed_dates:
        if parsed_dates["created_from"] > parsed_dates["created_to"]:
            abort(400, description="The start date must not be after the end date.")

    for name, parsed_date in parsed_dates.items():
        filters[name] = parsed_date.isoformat()

    return filters

# build the SQL query
def _build_query(dataset_key, filters):
    dataset = DATASETS[dataset_key]
    conditions = []
    params = []

    for filter_name, column in FILTER_FIELDS.items():
        value = filters.get(filter_name, "")
        if value:
            column_name = dataset.get(filter_name, column)
            conditions.append(f"{column_name} = %s")
            params.append(value)

    if filters.get("created_from"):
        conditions.append("created_at >= %s::date")
        params.append(filters["created_from"])
    if filters.get("created_to"):
        conditions.append("created_at < (%s::date + INTERVAL '1 day')")
        params.append(filters["created_to"])

    where_clause = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    sql = (
        f"SELECT {dataset['columns']} FROM {dataset['table']}"
        f"{where_clause} ORDER BY created_at DESC, request_id ASC LIMIT %s"
    )
    return sql, [*params, RESULT_LIMIT]

# get records from database
def _fetch_records(sql, params):
    connection_settings = {
        "host": os.environ.get("PG_HOST", "localhost"),
        "port": os.environ.get("PG_PORT", "5432"),
        "dbname": os.environ.get("PG_DB", "cs236"),
        "user": os.environ.get("PG_USER", "cs236"),
        "password": os.environ.get("PG_PASSWORD", "cs236"),
        "row_factory": dict_row,
        "connect_timeout": 5,
    }
    with psycopg.connect(**connection_settings) as connection:
        return connection.execute(sql, params).fetchall()

# flask route
@app.get("/")
def index():
    dataset_key = request.args.get("dataset", "unified")
    if dataset_key not in DATASETS:
        abort(400, description="Choose one of the available datasets.")

    filters = _filters_from_request()
    sql, params = _build_query(dataset_key, filters)
    error = None
    records = []
    try:
        records = _fetch_records(sql, params)
    except psycopg.Error:
        app.logger.exception("PostgreSQL request failed")
        error = (
            "Could not retrieve records from PostgreSQL. Check the server log "
            "and database connection settings."
        )

    return render_template(
        "index.html",
        datasets=DATASETS,
        dataset_key=dataset_key,
        filters=filters,
        records=records,
        result_limit=RESULT_LIMIT,
        statuses=STATUSES,
        channels=CHANNELS,
        error=error,
    ), (503 if error else 200)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.environ.get("WEBUI_PORT", "5000")))
