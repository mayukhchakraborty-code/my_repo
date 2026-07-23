# DNV Error Dashboard — Full Project Flow & Architecture Guide

> A reference document for building data dashboards with Flask, Snowflake, and vanilla JS.
> Written to explain every decision made, so you can replicate the pattern for any future project.

---

## 1. Where It Started — Understanding the Problem

The starting point was a raw data file: `dnv_errors_2026-06-09.csv` exported from Snowflake. Before writing a single line of code, the first step was **reading and understanding the data structure**. This is non-negotiable — you cannot design a meaningful dashboard without knowing what your fields mean and what relationships exist between them.

The CSV had 33 columns and ~550 rows. Key fields identified:

| Field | Role in Dashboard |
|---|---|
| `ERROR_ID` | Unique identifier |
| `VESSEL_NAME` / `IMO` | The vessel the error belongs to |
| `CUSTOMER_NAME` | Which company owns the vessel (vitol, teekay, etc.) |
| `CHECK_NAME` / `CHECK_GROUP` | Type of data quality error |
| `DNV_STATUS` | Whether it's resolved (`DONE`) or open (`TODO`) |
| `DETAILS` | Full text description of the error |
| `RECOMMENDATION` | What action should be taken |
| `LAST_UPDATED` / `INGESTION_TIME` | Time dimensions for trending |
| `DATASET` | Source system that raised the error |

The data parsing step also computed summary statistics — counts by customer, check type, status, monthly trend — which directly informed what KPIs and charts to build. You should always do this before designing UI.

---

## 2. Architecture Decision — Why This Stack

### Why Flask (not Django, FastAPI, etc.)?
Flask was chosen because it is the lightest Python web framework. For a single-purpose internal dashboard with a handful of API endpoints, Flask's minimal overhead is ideal. Django would add unnecessary complexity (ORM, admin, migrations — none needed here). FastAPI would work equally well but adds async complexity that isn't necessary for this use case.

### Why vanilla JavaScript (not React/Vue)?
The dashboard is a single-page application with moderate interactivity — tabs, charts, a searchable table, expandable rows. This does not justify a frontend framework. React or Vue would require a build step (Node.js, npm, webpack/vite), separate deployment, and CORS configuration. With Flask serving Jinja2 templates directly, the HTML is served from the same origin, there is no build step, and anyone can open the folder and run it. For internal tools, simplicity of operation beats code elegance.

### Why Chart.js (not D3, Plotly, etc.)?
Chart.js is loaded from a CDN in a single `<script>` tag. It covers all chart types needed (bar, line, doughnut) with a clean API. D3 is extremely powerful but requires significantly more code for simple charts. Plotly is good but heavier. Chart.js hits the sweet spot for dashboard-grade charts with minimal code.

### Why Snowflake connector (not SQLAlchemy)?
The `snowflake-connector-python` library is the official Snowflake Python connector. It supports all authentication methods natively — including `externalbrowser` for SSO, which no ORM-level abstraction handles cleanly. SQLAlchemy has a Snowflake dialect but it adds an abstraction layer that complicates auth handling.

---

## 3. The Two-Phase Build Strategy

The project was built in **two explicit phases**. This is an important pattern.

### Phase 1 — HTML Prototype with Embedded Data

The first deliverable was a **static HTML file** (`dnv_dashboard.html`) with the CSV data embedded directly as a JavaScript array. No server, no database, no installation.

Why start this way:
- It lets you validate the UI design instantly without any infrastructure
- Anyone can open the file in a browser with zero setup
- You can share it for feedback before investing in backend work
- If the design needs changes, you change one file, not five

The data pipeline for the prototype:
1. Python reads the CSV using the standard `csv.DictReader`
2. Multi-line fields (the `DETAILS` column had embedded newlines) are sanitised — newlines stripped, text truncated to 500 chars to keep payload size manageable
3. The clean list of dicts is serialised to JSON with `json.dumps(separators=(',', ':'))` — compact form to minimise file size
4. That JSON string is injected directly into the HTML inside `const RAW_DATA = [...];`

The result is a fully self-contained ~120KB HTML file that runs entirely in the browser.

### Phase 2 — Flask App with Live Snowflake Connection

Once the design was validated, the prototype was converted into a proper web application. The key change: instead of `const RAW_DATA = [...]` hardcoded in the page, the JavaScript calls `fetch('/api/errors')` to get live data from Snowflake.

This is the pattern to follow every time: **prototype first with static data, productionise second with a real backend.** It separates design validation from engineering complexity.

---

## 4. Project Structure — Every File Explained

```
dnv_error_dashboard/
├── app.py                  ← The entire backend
├── requirements.txt        ← Python dependencies
├── .env.example            ← Credential template (committed to git)
├── .env                    ← Actual credentials (NEVER committed)
├── .gitignore              ← Excludes .env, venv, __pycache__
├── README.md               ← Setup and run instructions
├── PROJECT_FLOW.md         ← This document
├── templates/
│   ├── login.html          ← Snowflake login page
│   └── index.html          ← Main dashboard
└── static/                 ← Empty now; for future CSS/JS files
```

### Why `templates/` and `static/`?
Flask has a convention: HTML templates go in `templates/`, and static assets (CSS files, images, JS files you write yourself) go in `static/`. Flask's `render_template("index.html")` automatically looks inside `templates/`. This separation is a Flask standard and also keeps things clean when the project grows.

### Why `.env.example` and `.env` as separate files?
`.env` contains real credentials — Snowflake account, username, password. It must never be committed to git. `.env.example` is a template with placeholder values. It is committed to git so that anyone who clones the repo knows exactly what credentials they need to provide. The `.gitignore` file explicitly excludes `.env` to prevent accidental commits.

---

## 5. The Backend — `app.py` Architecture

The backend has four logical sections.

### 5.1 Configuration and State

```python
_sf_conn = None
_sf_lock = threading.Lock()
```

A module-level variable holds the single Snowflake connection. A `threading.Lock` guards it because Flask's development server can handle concurrent requests. The lock ensures two requests don't simultaneously try to use or replace the connection.

This works for a local single-user tool. For a multi-user deployment, you would use a connection pool instead (e.g., `snowflake.connector` with `pool_size`).

### 5.2 The SQL Query

The query is a single long `SELECT` with explicit column casts:

```sql
INGESTION_TIME::DATE::VARCHAR AS INGESTION_TIME
```

Why cast to VARCHAR? Snowflake's Python connector returns datetime objects for timestamp/date columns. Converting them to strings in SQL means the Python code receives plain strings, which JSON-serialise automatically without needing a custom encoder. This simplification avoids a common pain point.

### 5.3 Authentication — Three Methods

Three Snowflake authentication methods are supported. Each maps to a different `authenticator` value in the connector:

**External Browser (SSO):**
```python
base["authenticator"] = "externalbrowser"
```
When `snowflake.connector.connect()` is called with this authenticator, the connector opens the user's default browser to an SSO URL (Okta, Azure AD, ADFS, etc.). The function blocks — it waits for the browser authentication to complete. Once the user authenticates in the browser, the token is returned to the connector and the connection is established. From the Flask perspective, the `/api/login` POST request simply takes longer to return while the user is authenticating.

**Key Pair:**
```python
private_key = load_pem_private_key(pk_bytes, password=passphrase)
base["private_key"] = private_key.private_bytes(Encoding.DER, PrivateFormat.PKCS8, NoEncryption())
```
The `.p8` or `.pem` key file is read from disk, decrypted if passphrase-protected, then converted to DER format (which is what the Snowflake connector expects). This is the most secure method for service accounts and automated scripts.

**Username/Password:**
```python
base["password"] = params.get("password", "")
```
Straightforward — only used when the account has password authentication enabled.

### 5.4 The `login_required` Decorator

```python
def login_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("logged_in"):
            if request.path.startswith("/api/"):
                return jsonify({"success": False, "redirect": "/login"}), 401
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return decorated
```

This is a Python decorator — a function that wraps another function to add behaviour before it runs. `@login_required` is placed above any route that requires authentication. It checks Flask's session (a server-side cookie). If the user isn't logged in, API routes return a 401 JSON response (so the frontend can handle it in JavaScript), while page routes do an HTTP redirect to `/login`.

The `@wraps(f)` call preserves the original function's name and docstring — without it, Flask's route registration can break when multiple routes use the same decorator.

### 5.5 Session Management

After a successful login:
```python
session["logged_in"] = True
session["sf_user"] = sf_user
session["sf_warehouse"] = sf_warehouse
```

Flask sessions are stored as signed cookies in the browser (signed with `app.secret_key`, not encrypted). They persist until the browser closes or `session.clear()` is called on logout. The Snowflake connection object itself is stored in the module-level `_sf_conn` variable — not the session — because Python objects cannot be serialised into a cookie.

---

## 6. The Frontend — How the Dashboard Works

### 6.1 Login Page (`login.html`)

The login page is pure HTML + CSS + JavaScript. It has no external dependencies. Key interaction patterns:

**Tab switching** (`setAuth(method)`) — Three buttons behave as tabs. Clicking one adds the `active` CSS class to that button (which changes its background colour via CSS), shows/hides the relevant form fields, and updates a hidden `<input id="authMethod">` with the selected method value. This hidden input is read when the form is submitted.

**The SSO waiting state** — When Browser/SSO is selected and the user clicks Connect, the `handleLogin` function shows a "browser window opened" message with a spinner before the `fetch('/api/login')` call returns. This is important UX because the call will block for 15-60 seconds while the user authenticates in the browser. Without this feedback, users think the page has frozen.

**Form submission via `fetch()`** — The form's `onsubmit` handler calls `event.preventDefault()` to stop the browser's default form submission (which would reload the page). Instead it uses the Fetch API to POST JSON to `/api/login`. On success it redirects with `window.location.href = '/'`. On failure it shows an error message in-place without reloading.

### 6.2 Dashboard Page (`index.html`) — Data Flow

When the dashboard loads, `window.onload = loadData` fires. The flow:

```
loadData()
  → fetch('/api/errors')
      → Flask queries Snowflake
      → Returns JSON { success, count, fetched_at, data: [...] }
  → RAW_DATA = json.data
  → filteredData = [...RAW_DATA]   (copy, not reference)
  → updateKPIs()   — reads RAW_DATA
  → buildCharts()  — reads RAW_DATA
  → populateFilters()  — reads RAW_DATA
  → renderTable()  — reads filteredData
```

`RAW_DATA` is never mutated after loading. `filteredData` is the working copy that changes when filters are applied. Charts and KPIs always read from `RAW_DATA` (they show totals, unaffected by filters). The table reads from `filteredData` (it shows the filtered subset).

### 6.3 Charts — The `counter()` Pattern

All charts are built from the same helper:

```javascript
function counter(arr, key) {
  const c = {};
  arr.forEach(r => { const v = r[key] || 'Unknown'; c[v] = (c[v]||0)+1; });
  return c;
}
```

This takes an array of objects and a field name, and returns `{ value: count }`. It's the JavaScript equivalent of SQL `GROUP BY key, COUNT(*)`. Every chart calls this, sorts the result, and passes it to Chart.js. This single function powers five different charts.

Charts are stored in a `charts` object keyed by canvas ID. Before building a chart, `dc(id)` (destroy chart) is called to remove the previous instance. Without this, Chart.js throws an error on refresh because it tries to create a second chart on a canvas that already has one.

### 6.4 The Error Fixing Tab — Filtering, Sorting, Pagination

**Filtering** — `applyFilters()` reads five filter controls, then does a single-pass `Array.filter()` over `RAW_DATA` with all conditions chained. The result is assigned to `filteredData` and `renderTable()` is called. No server round-trip needed — all data is already in the browser.

**Cascading dropdown** — When a customer is selected, the vessel dropdown is repopulated to show only vessels belonging to that customer. This is done by filtering `RAW_DATA` to find vessels where `CUSTOMER_NAME` matches, then rebuilding the `<select>` options.

**Sorting** — `sortTable(key)` stores the current sort key and direction (`+1` or `-1`) in `sortState`. It calls `Array.sort()` on `filteredData` with a comparator that uses the stored direction. Each click on a column header toggles direction if the same column is clicked again, or resets to ascending for a new column.

**Pagination** — `renderTable()` takes a slice of `filteredData` using `Array.slice(start, end)` where `start = (currentPage - 1) * PAGE_SIZE`. Only one page of rows is rendered into the DOM at a time, which keeps the page fast even with thousands of rows. The pagination controls are buttons that call `goPage(n)`, which updates `currentPage` and calls `renderTable()` again.

**Expandable detail rows** — Each data row in the table has a "sibling" detail row immediately after it in the DOM. The detail row contains a `<div class="detail-panel">` that is `display:none` by default. `toggleDetail()` adds the `open` class to this div (which sets `display:block` via CSS), and closes any other open panels by removing `open` from all `.detail-panel` elements. This is a common pattern for accordion/expandable rows — the detail content is always in the DOM, just hidden.

### 6.5 Session Expiry Handling

```javascript
if (resp.status === 401) {
  const json = await resp.json().catch(() => ({}));
  if (json.expired || json.redirect) {
    window.location.href = '/login';
    return;
  }
}
```

Snowflake SSO tokens typically expire after one hour. When `is_connection_alive()` fails in the backend, Flask returns a 401. The frontend catches this specific response code and redirects to the login page rather than showing a confusing error banner. The `.catch(() => ({}))` handles the edge case where the 401 response body isn't valid JSON.

---

## 7. The CSS Design System

All colours are defined as CSS custom properties (variables) in `:root`. This means:

1. Changing the colour scheme requires editing exactly one block
2. Every component picks up the change automatically
3. The dark theme is consistent across all elements

The design uses a layered surface system: `--bg` (page background) → `--surface` (cards, header) → `--surface2` (inputs, table headers, nested elements). This creates visual depth without using box shadows everywhere.

Status colours (`--green` for DONE, `--red` for TODO) are used consistently across KPI cards, badges, and status indicators. The three-character top border on KPI cards (the `::before` pseudo-element) is the only visual decoration — it provides colour-coding without being distracting.

---

## 8. The Account Normalisation Function

```python
def _normalize_account(raw: str) -> str:
    for prefix in ("https://", "http://"):
        if acct.lower().startswith(prefix):
            acct = acct[len(prefix):]
    acct = acct.split("/")[0]
    suffix = ".snowflakecomputing.com"
    if acct.lower().endswith(suffix):
        acct = acct[: -len(suffix)]
    return acct
```

Users often paste the full Snowflake URL from their browser (`https://xy12345.us-east-1.snowflakecomputing.com`) into the account field instead of just the identifier (`xy12345.us-east-1`). This function strips all the common variations so the user isn't penalised for a reasonable mistake. Always sanitise user input that will be used in a connection string — both for usability and security.

---

## 9. Security Decisions

**Credentials never stored:** Snowflake passwords and key passphrases are used once to establish a connection and then discarded. They are not stored in the Flask session (which lives in a browser cookie), not written to disk, and not logged.

**`.env` excluded from git:** The `.gitignore` file explicitly lists `.env`. The `.env.example` file with placeholder values is committed instead. This is the industry standard for managing local secrets.

**Flask secret key:** `app.secret_key` signs the session cookie. If someone modifies the cookie, Flask detects it and invalidates the session. In production this must be a long random string set as an environment variable, not the default placeholder.

**`READER` role hardcoded:** The Snowflake role is set to `READER` in `build_connection()`. This means the dashboard can only query data, never modify it. For a read-only analytics tool this is the right approach — principle of least privilege.

---

## 10. The Deployment-Ready Patterns Built In

Even though the app runs locally, several choices make future deployment straightforward:

**Port from environment:** `port = int(os.getenv("PORT", 5000))` — cloud platforms (Heroku, Railway) inject a `PORT` environment variable. This line means the app works locally on 5000 and on any cloud platform without code changes.

**`host="0.0.0.0"`:** Binds to all network interfaces, not just localhost. Required for container deployments.

**`load_dotenv()`:** The `python-dotenv` library reads `.env` files locally. On cloud platforms, environment variables are injected directly by the platform — `load_dotenv()` does nothing if no `.env` file exists, so the same code works in both environments.

**`flask-cors`:** Cross-Origin Resource Sharing is configured. When the frontend and backend are on different domains (common in cloud deployments), CORS headers are required for browser requests to succeed.

To deploy to Railway or Heroku, the only additions needed are a `Procfile`:
```
web: gunicorn app:app
```
and `gunicorn` in `requirements.txt`. Everything else is already correct.

---

## 11. The Full Request Lifecycle — End to End

Here is what happens from the moment a user opens their browser to the moment they see data:

1. User runs `python app.py` — Flask starts, binds to port 5000
2. User opens `http://localhost:5000` in browser
3. Browser sends `GET /` to Flask
4. `@login_required` checks `session["logged_in"]` — not set — redirects to `/login`
5. Browser receives `302 Redirect` to `/login`, follows it
6. Flask renders `login.html` and sends it to the browser
7. User selects "Browser / SSO", enters account and username, clicks Connect
8. JavaScript calls `fetch('/api/login', {method:'POST', body: JSON.stringify({...})})`
9. Flask receives the POST, calls `build_connection()` with `authenticator='externalbrowser'`
10. `snowflake.connector.connect()` opens the system browser to the SSO URL
11. The Flask request thread blocks, waiting for the SSO flow to complete
12. User authenticates in the browser tab (Okta/Azure AD/etc.)
13. Snowflake sends the auth token back to the connector
14. `build_connection()` returns a live connection object
15. Flask pings Snowflake with `SELECT CURRENT_USER()...` to verify
16. Flask stores the connection in `_sf_conn`, sets `session["logged_in"] = True`
17. Flask returns `{"success": true, "user": "MAYUKH@...", ...}`
18. JavaScript receives success, waits 1 second, sets `window.location.href = '/'`
19. Browser navigates to `/`
20. `@login_required` checks session — logged in — renders `index.html` with `sf_user` injected via Jinja2 template variable
21. `window.onload` fires, calls `loadData()`
22. JavaScript calls `fetch('/api/errors')`
23. Flask's `api_errors()` acquires the lock, gets `_sf_conn`
24. `is_connection_alive()` runs `SELECT 1` to verify the connection
25. The main query runs: `SELECT * FROM enriched_dnv_errors ORDER BY last_updated DESC`
26. Rows are fetched, DETAILS truncated to 600 chars, returned as JSON
27. JavaScript receives the JSON, sets `RAW_DATA`, calls `updateKPIs()`, `buildCharts()`, `populateFilters()`, `renderTable()`
28. Charts render via Chart.js, table renders with the first 15 rows
29. User sees the fully populated dashboard

---

## 12. Key Patterns to Reuse in Future Projects

**Prototype → Production:** Always build a static HTML prototype first. Validate the design with real data. Then add the backend.

**Separate data from presentation:** `RAW_DATA` (immutable, full dataset) vs `filteredData` (working copy for the table). Charts read from `RAW_DATA`; the table reads from `filteredData`. This keeps filtering from accidentally affecting KPIs.

**Module-level connection with a lock:** For local single-user tools, one module-level connection is enough. Guard it with `threading.Lock`. For multi-user production, swap it for a connection pool.

**Decorator for auth:** The `@login_required` decorator is reusable. Write it once, apply it to any route. It handles both page routes (redirect) and API routes (401 JSON) based on the request path.

**Counter function:** The `counter(arr, key)` JavaScript function is a general-purpose group-by. Every analytics dashboard needs this. Write it once, use it for every chart.

**Account normalisation:** Any time a user types a server/account identifier, normalise it. Strip protocols, trailing slashes, domain suffixes. Users will paste the full URL. Handle it gracefully.

**CSS variables for theming:** Define all colours in `:root`. Use semantic names (`--accent`, `--surface`, `--text-muted`) not value names (`--blue`, `--gray`). Changing the theme later is a one-line edit.

**`.env.example` in git, `.env` never in git:** Mandatory for any project with credentials. Non-negotiable.

---

*End of document.*
