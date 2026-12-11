import os
import re
from datetime import date, datetime, timedelta

import psycopg
from flask import Flask, abort, redirect, render_template, request, url_for
from psycopg.rows import dict_row

app = Flask(__name__)


@app.template_filter("dt")
def format_datetime(value):
    """Show timestamps as 2026-10-05 14:32 (no seconds) in the result views."""
    return value.strftime("%Y-%m-%d %H:%M") if value else ""


@app.errorhandler(400)
@app.errorhandler(404)
def friendly_error(err):
    """Show bad-request / not-found errors inside the normal page layout."""
    return render_template("error.html", code=err.code, message=err.description), err.code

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

    try:
        choices = _form_choices()  # suggestions for the agency / request type filters
    except psycopg.Error:
        choices = {"request_types": [], "agencies": []}
    return render_template(
        "index.html",
        **choices,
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


# ---------------------------------------------------------------------------- insert
# New requests go into the unified table only (the spec's bonus feature). Each city has
# the same rules Phase 1 used when cleaning, so an inserted row looks like a cleaned one.
CITY_RULES = {
    "New York": {
        "source": "NYC311", "prefix": "NYC",
        "zip": re.compile(r"^1(0[0-4]|1[0-6])\d\d$"),        # 100xx-104xx, 110xx-116xx
        "zip_hint": "NYC ZIPs are 100xx–104xx or 110xx–116xx",
        "box": (40.45, 40.95, -74.30, -73.65),               # same box as clean_nyc.py
    },
    "Los Angeles": {
        "source": "LA311", "prefix": "LA",
        "zip": re.compile(r"^9[01]\d{3}$"),                    # 900xx-918xx
        "zip_hint": "LA ZIPs are 900xx–918xx",
        "box": (33.65, 34.40, -118.70, -118.10),             # same box as clean_la.py
    },
}

# IDs for web-created rows come from a PostgreSQL sequence, so two people submitting at
# the same moment still get different numbers. source_id = WEB-000001 can't clash with
# real IDs (NYC's are numbers, LA's look like 1-4601720641), and the table's UNIQUE
# (source, source_id) and PRIMARY KEY (request_id) back this up.
CREATE_SEQUENCE_SQL = "CREATE SEQUENCE IF NOT EXISTS web_request_seq"

INSERT_SQL = """
INSERT INTO unified (
    request_id, source, source_id, city, created_at, closed_at, updated_at,
    request_type, request_subtype, agency, agency_name, status, status_raw,
    channel, channel_raw, address, street_name, zipcode, district,
    council_district, police_precinct, latitude, longitude,
    closed_before_created, is_valid_resolution, resolution_hours,
    created_date, created_year, created_month, created_day, created_hour, created_dow
) VALUES (
    %(request_id)s, %(source)s, %(source_id)s, %(city)s, %(created_at)s, %(closed_at)s, %(updated_at)s,
    %(request_type)s, %(request_subtype)s, %(agency)s, %(agency_name)s, %(status)s, %(status_raw)s,
    %(channel)s, %(channel_raw)s, %(address)s, NULL, %(zipcode)s, %(district)s,
    NULL, NULL, %(latitude)s, %(longitude)s,
    FALSE, %(is_valid_resolution)s, %(resolution_hours)s,
    %(created_date)s, %(created_year)s, %(created_month)s, %(created_day)s, %(created_hour)s, %(created_dow)s
)
RETURNING request_id
"""

# form field -> max length, matching the column sizes in create_tables.sql
TEXT_LIMITS = {"request_type": 200, "request_subtype": 200, "agency": 10,
               "agency_name": 200, "address": 200, "district": 60}


def _parse_dt(text):
    """HTML datetime-local value (2026-12-10T14:30) -> datetime, or None if empty."""
    return datetime.fromisoformat(text) if text else None


def _validate_new_request(form):
    """Check the form and build the row to insert.

    Returns (row, errors). errors maps a field name to a message; row is only
    complete when errors is empty. Every rule here mirrors a constraint on the
    unified table, so bad input gets a friendly message instead of a database error.
    """
    f = {k: (form.get(k) or "").strip() for k in (
        "city", "request_type", "request_subtype", "agency", "agency_name", "status",
        "channel", "created_at", "closed_at", "address", "zipcode", "district",
        "latitude", "longitude")}
    errors = {}

    rules = CITY_RULES.get(f["city"])
    if not rules:
        errors["city"] = "Choose New York or Los Angeles."
    for name in ("request_type", "agency"):
        if not f[name]:
            errors[name] = "Required."
    for name, limit in TEXT_LIMITS.items():
        if len(f[name]) > limit:
            errors[name] = f"At most {limit} characters."
    if f["status"] not in STATUSES:
        errors["status"] = "Choose a status from the list."
    if f["channel"] not in CHANNELS:
        errors["channel"] = "Choose a channel from the list."

    # times: created is required and can't be in the future; closed is optional
    now = datetime.now().replace(microsecond=0)
    created = closed = None
    try:
        created = _parse_dt(f["created_at"])
        if created is None:
            errors["created_at"] = "Required."
        elif created > now + timedelta(minutes=5):
            errors["created_at"] = "Can't be in the future."
    except ValueError:
        errors["created_at"] = "Not a valid date and time."
    try:
        closed = _parse_dt(f["closed_at"])
    except ValueError:
        errors["closed_at"] = "Not a valid date and time."
    if closed and created and closed < created:
        errors["closed_at"] = "Can't be before the created time."
    if closed and f["status"] in ("OPEN", "IN_PROGRESS", "PENDING"):
        errors["closed_at"] = f"An {f['status'].replace('_', ' ').lower()} request has no closed time."

    # location: ZIP and coordinates must belong to the chosen city
    if f["zipcode"]:
        if not re.fullmatch(r"\d{5}", f["zipcode"]):
            errors["zipcode"] = "Must be 5 digits."
        elif rules and not rules["zip"].match(f["zipcode"]):
            errors["zipcode"] = rules["zip_hint"] + "."
    lat = lon = None
    if f["latitude"] or f["longitude"]:
        try:
            lat, lon = float(f["latitude"]), float(f["longitude"])
            if rules:
                lat0, lat1, lon0, lon1 = rules["box"]
                if not (lat0 <= lat <= lat1 and lon0 <= lon <= lon1):
                    errors["latitude"] = (f"Outside {f['city']} (latitude {lat0}–{lat1}, "
                                          f"longitude {lon0}–{lon1}).")
        except ValueError:
            errors["latitude"] = "Enter both latitude and longitude as numbers, or neither."

    if errors:
        return f, errors

    # derived columns, computed the same way as Phase 1's add_derived()
    valid = f["status"] == "CLOSED" and closed is not None
    row = {
        "source": rules["source"], "city": f["city"],
        "created_at": created, "closed_at": closed, "updated_at": now,
        "request_type": f["request_type"], "request_subtype": f["request_subtype"] or None,
        "agency": f["agency"].upper(), "agency_name": f["agency_name"] or None,
        "status": f["status"], "status_raw": f["status"],
        "channel": f["channel"], "channel_raw": "WebUI form",
        "address": f["address"] or None, "zipcode": f["zipcode"] or None,
        "district": f["district"] or None, "latitude": lat, "longitude": lon,
        "is_valid_resolution": valid,
        "resolution_hours": round((closed - created).total_seconds() / 3600, 4) if valid else None,
        "created_date": created.date(), "created_year": created.year,
        "created_month": created.month, "created_day": created.day,
        "created_hour": created.hour, "created_dow": created.strftime("%a"),
    }
    return row, {}


def _insert_request(row):
    """Insert one row into unified in a single transaction and return its request_id."""
    prefix = CITY_RULES[row["city"]]["prefix"]
    with _connect() as connection:  # commits on success, rolls back on any error
        connection.execute(CREATE_SEQUENCE_SQL)
        n = connection.execute("SELECT nextval('web_request_seq') AS n").fetchone()["n"]
        row = dict(row, source_id=f"WEB-{n:06d}", request_id=f"{prefix}-WEB-{n:06d}")
        return connection.execute(INSERT_SQL, row).fetchone()["request_id"]


def _form_choices():
    """Request types and agencies already in the database, for the form's suggestions.

    Read once and cached: the lists only help with typing, and SELECT DISTINCT over
    1.6M rows doesn't need to run on every page load.
    """
    if not hasattr(_form_choices, "cache"):
        with _connect() as connection:
            _form_choices.cache = {
                key: [r["v"] for r in connection.execute(
                    f"SELECT DISTINCT {col} AS v FROM unified ORDER BY 1").fetchall()]
                for key, col in (("request_types", "request_type"), ("agencies", "agency"))
            }
    return _form_choices.cache


@app.route("/new", methods=["GET", "POST"])
def new_request():
    errors, error = {}, None
    values = {"status": "OPEN", "channel": "ONLINE",
              "created_at": datetime.now().strftime("%Y-%m-%dT%H:%M")}
    if request.method == "POST":
        values, errors = _validate_new_request(request.form)
        if not errors:
            try:
                new_id = _insert_request(values)
                return redirect(url_for("created", request_id=new_id))
            except psycopg.Error as exc:
                app.logger.exception("insert failed")
                error = f"PostgreSQL rejected the record: {exc.diag.message_primary or exc}"
        values = request.form  # redisplay exactly what the user typed
    try:
        choices = _form_choices()
    except psycopg.Error:
        choices = {"request_types": [], "agencies": []}
    return render_template("new.html", values=values, errors=errors, error=error,
                           statuses=STATUSES, channels=CHANNELS, cities=CITY_RULES,
                           **choices), (400 if errors or error else 200)


@app.get("/created/<request_id>")
def created(request_id):
    """Confirmation page: reads the new row back from PostgreSQL to prove it was stored."""
    with _connect() as connection:
        record = connection.execute(
            "SELECT * FROM unified WHERE request_id = %s", [request_id]).fetchone()
    if record is None:
        abort(404, description="No request with that ID.")
    return render_template("created.html", record=record)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.environ.get("WEBUI_PORT", "5000")))
