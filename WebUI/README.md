# WebUI (Phase 3)

A lightweight Flask app for searching, filtering and adding service requests in the
PostgreSQL database from Phase 2. Users can browse the cleaned NYC dataset, the cleaned
LA dataset or the unified table.

- Dataset selection, every filter and paging run as SQL queries in PostgreSQL. The app
  never loads a full dataset into memory.
- New requests are written straight to the `unified` table.

**Stack:** Flask 3 with Jinja templates, and psycopg 3 for PostgreSQL. Plain HTML, CSS and
a little JavaScript, with no front-end framework or build step.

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

While working on the UI, run it in debug mode instead. Flask then restarts when `app.py`
changes and reloads templates on every request, so a browser refresh shows each edit:

```bash
cd WebUI
python3 -m flask --app app run --debug
```

> **Linux + Flatpak VS Code:** the built-in terminal runs in a sandbox and can't see
> `docker`. Start PostgreSQL from a normal system terminal. Flask itself runs fine in
> either one.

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

## Search page (`/`)

- Select `nyc_clean`, `la_clean`, or `unified`.
- Filter by source city, inclusive creation-date range, status, agency/owner, request
  type, standardized submission channel, and postal code. Multiple filters can be combined.
- Agency and request type suggest the values that exist in the database. The suggestions
  come from one `SELECT DISTINCT` that is cached after its first run.
- Active filters appear as chips under the form. Click a chip's × to remove just that
  filter.
- Results are paginated in PostgreSQL with `LIMIT`/`OFFSET`, newest first (ties broken by
  `request_id` so pages never overlap). Page size is 25, 50 (default) or 100 rows. A
  `count(*)` with the same filters gives the "Showing X–Y of N" total. Paging stops at
  page 200, because deep OFFSETs get slow; narrow the date range to reach older records.
  Bad `page`/`page_size` values fall back to safe defaults.
- Dataset/table and field names come from fixed server-side allowlists. User-provided
  filter values are sent as SQL parameters.

### Viewing results

- **Cards** (default) or **Table**, chosen with the toggle above the results. The choice
  is remembered in the browser.
- **Details window:** clicking a card or a table row (or pressing Enter on it) opens a
  window over the page with all the record's fields and its time to close.
  - Close it with ×, Esc, or a click outside it.
  - It uses the browser's built-in `<dialog>`, so keyboard focus stays inside while it
    is open.
  - It shows data already on the page, so opening it runs no extra query.
- **Formatting:** statuses are color-coded pills, timestamps are shown to the minute,
  and empty values show as "—".

## Inserting a new request

**New request** (`/new`) adds a record to the `unified` table:

- **Required:** city, request type, agency code, status, channel and created time.
  Status and channel are dropdowns of the standardized values. Request type and agency
  suggest values already in the database.
- **Checked by the app** before anything is written, using the same rules as Phase 1
  cleaning and the table's CHECK constraints:
  - Created time can't be in the future, and closed time can't be before created.
  - Open, in-progress and pending requests can't have a closed time.
  - The ZIP and coordinates must lie inside the chosen city.
  - Text fits the column sizes.
  - Errors are shown next to each field, and the form keeps what was typed.
- **Unique ID:** taken from a PostgreSQL sequence (`web_request_seq`, created on first
  use). For example `source_id = WEB-000001` and `request_id = NYC-WEB-000001`.
  - These can't clash with real IDs.
  - The table's primary key and `UNIQUE (source, source_id)` back this up.
- **Derived columns** are computed the same way as in Phase 1: the `created_*` date
  parts, `is_valid_resolution` and `resolution_hours` (only for CLOSED requests that
  have a closed time).
- **One transaction:** the row is written with a single parameterized
  `INSERT ... RETURNING request_id`. The confirmation page then reads the row back
  from PostgreSQL.
- **Seeing it in search:** new rows have the newest `created_at`, so they show up at
  the top of the unified results.

Reloading the database (`Database-Population/run_all.sh`) recreates the tables and
deletes inserted rows. To remove them without a reload:
`DELETE FROM unified WHERE source_id LIKE 'WEB-%';`

## Interface

- **Light and dark mode:** follows the operating system until the moon/sun button is
  used, then the choice is remembered. Muted pastel colors, with the Plus Jakarta Sans
  font from Google Fonts and the system font as a fallback when offline.
- **Phones and narrow windows:** the layout works down to phone width. Animations are
  turned off when the system asks for reduced motion.
- **Error pages:** bad requests and unknown pages (for example a reversed date range, or
  `/created/<id>` for a missing ID) get a styled page with a link back to search,
  instead of Flask's default.

## Files

| File | Purpose |
|---|---|
| `app.py` | Routes, filter and paging SQL, insert validation and `INSERT`, error handlers |
| `templates/base.html` | Shared layout: header, navigation, theme toggle, all CSS (color tokens for light and dark) |
| `templates/index.html` | Search page: filters, chips, cards/table, pager, details window |
| `templates/new.html` | New-request form |
| `templates/created.html` | Confirmation page that shows the inserted row read back from PostgreSQL |
| `templates/error.html` | 400/404 page |
| `requirements.txt` | `Flask`, `psycopg[binary]` |
