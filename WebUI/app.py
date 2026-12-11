import os
from datetime import date

import psycopg
from flask import Flask, abort, render_template, request
from psycopg.rows import dict_row

app = Flask(__name__)

# Result management: rows are fetched one page at a time with LIMIT/OFFSET, so the
# database never sends more than one page. The user picks the page size from this list.
PAGE_SIZES = (25, 50, 100)
DEFAULT_PAGE_SIZE = 50
# Deep OFFSETs get slow (PostgreSQL still walks the skipped rows), so paging stops here.
# Users who need older rows should narrow the date range instead.
MAX_PAGE = 200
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

# read page / page size from the URL, clamped to sane values
def _paging_from_request():
    try:
        page_size = int(request.args.get("page_size", DEFAULT_PAGE_SIZE))
    except ValueError:
        page_size = DEFAULT_PAGE_SIZE
    if page_size not in PAGE_SIZES:
        page_size = DEFAULT_PAGE_SIZE
    try:
        page = int(request.args.get("page", 1))
    except ValueError:
        page = 1
    return min(max(page, 1), MAX_PAGE), page_size

# build the WHERE clause shared by the page query and the count query
def _build_where(dataset_key, filters):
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
    return where_clause, params

# one page of rows, newest first; request_id breaks ties so pages never overlap
def _build_page_query(dataset_key, where_clause, params, page, page_size):
    dataset = DATASETS[dataset_key]
    sql = (
        f"SELECT {dataset['columns']} FROM {dataset['table']}"
        f"{where_clause} ORDER BY created_at DESC, request_id ASC LIMIT %s OFFSET %s"
    )
    return sql, [*params, page_size, (page - 1) * page_size]

# total number of matching rows (same filters, no LIMIT), for "page X of Y"
def _build_count_query(dataset_key, where_clause, params):
    return f"SELECT count(*) AS n FROM {DATASETS[dataset_key]['table']}{where_clause}", params

def _connect():
    connection_settings = {
        "host": os.environ.get("PG_HOST", "localhost"),
        "port": os.environ.get("PG_PORT", "5432"),
        "dbname": os.environ.get("PG_DB", "cs236"),
        "user": os.environ.get("PG_USER", "cs236"),
        "password": os.environ.get("PG_PASSWORD", "cs236"),
        "row_factory": dict_row,
        "connect_timeout": 5,
    }
    return psycopg.connect(**connection_settings)

# flask route
@app.get("/")
def index():
    dataset_key = request.args.get("dataset", "unified")
    if dataset_key not in DATASETS:
        abort(400, description="Choose one of the available datasets.")

    filters = _filters_from_request()
    page, page_size = _paging_from_request()
    where_clause, params = _build_where(dataset_key, filters)
    error = None
    records = []
    total = 0
    try:
        with _connect() as connection:
            count_sql, count_params = _build_count_query(dataset_key, where_clause, params)
            total = connection.execute(count_sql, count_params).fetchone()["n"]
            last_page = min(max(1, -(-total // page_size)), MAX_PAGE)
            page = min(page, last_page)  # e.g. page=999 -> last page
            page_sql, page_params = _build_page_query(
                dataset_key, where_clause, params, page, page_size)
            records = connection.execute(page_sql, page_params).fetchall()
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
        page=page,
        page_size=page_size,
        page_sizes=PAGE_SIZES,
        total=total,
        last_page=min(max(1, -(-total // page_size)), MAX_PAGE),
        max_page=MAX_PAGE,
        statuses=STATUSES,
        channels=CHANNELS,
        error=error,
    ), (503 if error else 200)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.environ.get("WEBUI_PORT", "5000")))
