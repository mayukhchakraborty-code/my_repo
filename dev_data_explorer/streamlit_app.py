"""
Data Explorer - browse Snowflake tables without writing SQL.

Runs in Snowsight (Streamlit in Snowflake) as a single file: paste it as the app's main
file. Needs only what Snowsight pre-installs (streamlit, pandas, snowpark).

Pick a database, schema and table, then choose columns, filters, grouping, sort and a
row limit. The app writes the SELECT for you, shows it, and runs it.

Read-only by design:
  * the only statements it sends are SELECT and SHOW;
  * table and column names come from INFORMATION_SCHEMA and are quoted, user values are
    bound as parameters, so nothing typed in the UI can change the SQL's shape;
  * there is no free-text SQL box.
Run the app with a read-only role (e.g. READER) for a second line of defence.

Raw file path: about 180 tables in DEV_CUSTOMER_DATA store the object key of the raw file
each row came from (RAW_FILENAME, SOURCE_FILE, S3_FILE, SOURCE_FILE_NAME, FILENAME,
FILE_NAME or KEY_PATH). When the table has one, every result row gets RAW_FILE_PATH (as
stored) and RAW_FILE_S3_URI (full s3:// path, worked out from SOURCE_FOLDER or the
database's stage locations).

Local run (optional): `streamlit run streamlit_app.py`. Outside Snowsight it connects with
the same settings as snowflake_llm_agent/connection.py (SSO in the browser, READER role).
"""
import datetime as dt
import io
import re

import pandas as pd
import streamlit as st

st.set_page_config(page_title="Data Explorer", layout="wide")

# Databases offered in the picker. Add more here if the app's role can read them.
DATABASES = ["DEV_CUSTOMER_DATA"]

MAX_ROWS = 10_000
DEFAULT_ROWS = 100

# Columns that hold the raw file's object key, in order of preference.
PATH_COLUMNS = ["RAW_FILENAME", "SOURCE_FILE", "S3_FILE", "SOURCE_FILE_NAME",
                "FILENAME", "FILE_NAME", "KEY_PATH"]
FOLDER_COLUMN = "SOURCE_FOLDER"  # some tables keep the s3:// folder separately

# Same settings as snowflake_llm_agent/connection.py; used only outside Snowsight.
LOCAL_CONFIG = {
    "account": "SIPNVNH-YQ43144",
    "user": "MAYUKH.CHAKRABORTY@ZERONORTH.COM",
    "warehouse": "ETL_WH_XSMALL",
    "role": "READER",
    "authenticator": "externalbrowser",
    "client_store_temporary_credential": True,
}


# =====================================================================================
# Connection: Snowsight session if there is one, otherwise the local SSO connection
# =====================================================================================

@st.cache_resource(show_spinner=False)
def _backend():
    try:
        from snowflake.snowpark.context import get_active_session

        return "snowpark", get_active_session()
    except Exception:
        import snowflake.connector

        snowflake.connector.paramstyle = "qmark"
        return "connector", snowflake.connector.connect(**LOCAL_CONFIG)


def run_query(sql, params=None):
    """Run a SELECT / SHOW with ? placeholders and return a DataFrame."""
    first = sql.lstrip().split(None, 1)[0].upper()
    if first not in ("SELECT", "WITH", "SHOW"):
        raise ValueError("This app only runs read-only statements.")
    kind, conn = _backend()
    if kind == "snowpark":
        q = conn.sql(sql, params=list(params)) if params else conn.sql(sql)
        return q.to_pandas()
    cur = conn.cursor()
    try:
        cur.execute(sql, list(params) if params else None)
        cols = [c[0] for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        cur.close()


def ident(name):
    """Quote an identifier exactly as INFORMATION_SCHEMA spells it."""
    return '"' + str(name).replace('"', '""') + '"'


def _norm_cols(df):
    """SHOW output comes back as name / "name" depending on the driver."""
    df = df.copy()
    df.columns = [str(c).strip('"').lower() for c in df.columns]
    return df


# =====================================================================================
# Metadata (cached)
# =====================================================================================

@st.cache_data(ttl=900, show_spinner=False)
def list_schemas(db):
    df = run_query(f"SELECT schema_name FROM {ident(db)}.information_schema.schemata "
                   "WHERE schema_name <> 'INFORMATION_SCHEMA' ORDER BY 1")
    return df.iloc[:, 0].tolist()


@st.cache_data(ttl=900, show_spinner=False)
def list_tables(db, schema):
    df = run_query(
        f"SELECT table_name, table_type, row_count, last_altered "
        f"FROM {ident(db)}.information_schema.tables WHERE table_schema = ? ORDER BY 1",
        [schema],
    )
    df.columns = [c.upper() for c in df.columns]
    return df


@st.cache_data(ttl=900, show_spinner=False)
def list_columns(db, schema, table):
    df = run_query(
        f"SELECT column_name, data_type FROM {ident(db)}.information_schema.columns "
        f"WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [schema, table],
    )
    df.columns = [c.upper() for c in df.columns]
    return df


@st.cache_data(ttl=3600, show_spinner=False)
def list_stages(db):
    """(schema, bucket, prefix, stage name) for every S3 stage in the database."""
    try:
        df = _norm_cols(run_query(f"SHOW STAGES IN DATABASE {ident(db)}"))
    except Exception:
        return []
    out = []
    for _, r in df.iterrows():
        url = str(r.get("url") or "").strip()
        if url.startswith("s3://"):
            bucket, _, prefix = url[5:].partition("/")
            out.append((r.get("schema_name"), bucket, prefix, str(r.get("name") or "")))
    return out


def find_path_column(columns):
    upper = {c.upper(): c for c in columns}
    for p in PATH_COLUMNS:
        if p in upper:
            return upper[p]
    return None


def s3_uri(path, schema, stages, folder=None):
    """Full s3:// URI for a stored object key, or '' when it can't be worked out."""
    if path is None or (isinstance(path, float) and pd.isna(path)) or str(path) == "":
        return ""
    p = str(path).strip()
    if p.startswith("s3://"):
        return p
    if folder and str(folder).startswith("s3://"):
        return str(folder).rstrip("/") + "/" + p.lstrip("/")
    best = None
    for s, bucket, prefix, _ in stages:
        if prefix and p.startswith(prefix):
            score = (s == schema, len(prefix))
            if best is None or score > best[0]:
                best = (score, f"s3://{bucket}/{p}")
    if best:
        return best[1]
    roots = {b for s, b, prefix, name in stages
             if s == schema and not prefix.strip("/") and "UNLOAD" not in name.upper()}
    if len(roots) == 1:
        return f"s3://{roots.pop()}/{p}"
    return ""


# =====================================================================================
# Query builder
# =====================================================================================

OPERATORS = [
    "equals", "not equals", "greater than", "greater or equal", "less than", "less or equal",
    "contains", "does not contain", "starts with", "is one of (comma separated)",
    "between (a, b)", "is empty", "is not empty",
]
AGGREGATES = ["COUNT", "COUNT DISTINCT", "SUM", "AVG", "MIN", "MAX"]


def _like(v):
    return v.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def build_where(filters, valid_cols):
    """filters: rows of (column, operator, value). Returns (sql, params, problems)."""
    parts, params, problems = [], [], []
    for col, op, val in filters:
        if not col or not op:
            continue
        if col not in valid_cols:
            problems.append(f"Unknown column {col}")
            continue
        c = ident(col)
        val = "" if val is None or (isinstance(val, float) and pd.isna(val)) else str(val).strip()
        if op == "is empty":
            parts.append(f"({c} IS NULL OR {c}::string = '')")
            continue
        if op == "is not empty":
            parts.append(f"({c} IS NOT NULL AND {c}::string <> '')")
            continue
        if val == "":
            problems.append(f"Filter on {col} ({op}) needs a value")
            continue
        simple = {"equals": "=", "not equals": "<>", "greater than": ">",
                  "greater or equal": ">=", "less than": "<", "less or equal": "<="}
        if op in simple:
            parts.append(f"{c} {simple[op]} ?")
            params.append(val)
        elif op == "contains":
            parts.append(f"{c}::string ILIKE ? ESCAPE '\\\\'")
            params.append(f"%{_like(val)}%")
        elif op == "does not contain":
            parts.append(f"({c} IS NULL OR {c}::string NOT ILIKE ? ESCAPE '\\\\')")
            params.append(f"%{_like(val)}%")
        elif op == "starts with":
            parts.append(f"{c}::string ILIKE ? ESCAPE '\\\\'")
            params.append(f"{_like(val)}%")
        elif op.startswith("is one of"):
            items = [x.strip() for x in val.split(",") if x.strip()]
            parts.append(f"{c} IN ({', '.join('?' for _ in items)})")
            params.extend(items)
        elif op.startswith("between"):
            items = [x.strip() for x in val.split(",")]
            if len(items) != 2 or not all(items):
                problems.append(f"Between on {col} needs two values: a, b")
                continue
            parts.append(f"{c} BETWEEN ? AND ?")
            params.extend(items)
    return (" AND ".join(parts), params, problems)


def build_query(db, schema, table, columns, path_col, folder_col, select_cols, filters,
                group_cols, measures, distinct, order_by, order_desc, limit, path_in_groups):
    """Returns (sql, params, problems, output_has_path)."""
    src = f"{ident(db)}.{ident(schema)}.{ident(table)}"
    where, params, problems = build_where(filters, set(columns))
    extra = []  # raw path columns appended to the select list
    group_cols = list(group_cols)

    if group_cols:
        if path_col and path_in_groups:
            group_cols = group_cols + [c for c in (path_col, folder_col) if c and c not in group_cols]
        sel = [ident(c) for c in group_cols]
        if not measures:
            measures = [("COUNT", "*")]
        for fn, col in measures:
            if col != "*" and col not in columns:
                problems.append(f"Unknown column {col}")
                continue
            alias = "ROW_COUNT" if (fn == "COUNT" and col == "*") else f"{fn.replace(' ', '_')}_{col}"
            target = "*" if col == "*" else ident(col)
            expr = (f"COUNT(DISTINCT {target})" if fn == "COUNT DISTINCT" else f"{fn}({target})")
            sel.append(f"{expr} AS {ident(alias)}")
        sql = f"SELECT {', '.join(sel)}\nFROM {src}"
        if where:
            sql += f"\nWHERE {where}"
        sql += f"\nGROUP BY {', '.join(ident(c) for c in group_cols)}"
        has_path = bool(path_col and path_in_groups)
    else:
        cols = list(select_cols) or list(columns)
        sel = [ident(c) for c in cols]
        if path_col:
            extra.append(f"{ident(path_col)} AS \"__RAW_PATH\"")
            if folder_col:
                extra.append(f"{ident(folder_col)} AS \"__RAW_FOLDER\"")
        sql = f"SELECT {'DISTINCT ' if distinct else ''}{', '.join(sel + extra)}\nFROM {src}"
        if where:
            sql += f"\nWHERE {where}"
        has_path = bool(path_col)

    if order_by:
        sql += f"\nORDER BY {ident(order_by)} {'DESC' if order_desc else 'ASC'} NULLS LAST"
    sql += f"\nLIMIT {int(limit)}"
    return sql, params, problems, has_path


def sql_for_display(sql, params):
    """The SQL with values filled in, for people to read (not what's executed)."""
    out, it = [], iter(params)
    for part in re.split(r"(\?)", sql):
        if part == "?":
            v = str(next(it, ""))
            out.append("'" + v.replace("'", "''") + "'")
        else:
            out.append(part)
    return "".join(out).replace('"__RAW_PATH"', '"RAW_FILE_PATH"').replace('"__RAW_FOLDER"', '"RAW_FILE_FOLDER"')


@st.cache_data(ttl=300, show_spinner=False)
def fetch(sql, params):
    return run_query(sql, list(params))


def add_raw_paths(df, schema, path_col, folder_col, stages, grouped):
    """Put RAW_FILE_PATH and RAW_FILE_S3_URI at the front of the results."""
    if grouped:
        path = df[path_col] if path_col in df.columns else None
        folder = df[folder_col] if folder_col and folder_col in df.columns else None
    else:
        path = df.pop("__RAW_PATH") if "__RAW_PATH" in df.columns else None
        folder = df.pop("__RAW_FOLDER") if "__RAW_FOLDER" in df.columns else None
    if path is None:
        return df
    folders = folder if folder is not None else pd.Series([None] * len(df), index=df.index)
    cache = {}
    uris = []
    for p, f in zip(path, folders):
        key = (p, f)
        if key not in cache:
            cache[key] = s3_uri(p, schema, stages, f)
        uris.append(cache[key])
    df = df.copy()
    df.insert(0, "RAW_FILE_S3_URI", uris)
    df.insert(0, "RAW_FILE_PATH", path.values)
    return df


# =====================================================================================
# UI
# =====================================================================================

def _no_rerun():
    import inspect

    try:
        ok = "on_click" in inspect.signature(st.download_button).parameters
        ver = tuple(int(x) for x in st.__version__.split(".")[:2])
        return {"on_click": "ignore"} if ok and ver >= (1, 43) else {}
    except Exception:
        return {}


def sidebar_pickers():
    with st.sidebar:
        st.header("1. Pick a table")
        db = st.selectbox("Database", DATABASES, key="db")
        try:
            schemas = list_schemas(db)
        except Exception as e:
            st.error(f"Can't list schemas in {db}: {e}")
            st.stop()
        schema = st.selectbox(f"Schema ({len(schemas)})", schemas, index=None,
                              placeholder="Choose a schema", key="schema")
        if not schema:
            return db, None, None, None
        tables = list_tables(db, schema)
        search = st.text_input("Search tables", key="table_search", placeholder="e.g. reports")
        names = tables["TABLE_NAME"].tolist()
        if search:
            names = [n for n in names if search.lower() in n.lower()]
        table = st.selectbox(f"Table ({len(names)})", names, index=None,
                             placeholder="Choose a table", key=f"table_{schema}")
        info = None
        if table:
            info = tables[tables["TABLE_NAME"] == table].iloc[0]
        st.caption("Read-only: this app only runs SELECT statements.")
    return db, schema, table, info


def filters_editor(columns, key):
    st.markdown("**Filters** (all must match)")
    empty = pd.DataFrame({"Column": pd.Series([], dtype="object"),
                          "Condition": pd.Series([], dtype="object"),
                          "Value": pd.Series([], dtype="object")})
    edited = st.data_editor(
        empty, num_rows="dynamic", hide_index=True, key=key,
        column_config={
            "Column": st.column_config.SelectboxColumn(options=columns, required=True, width="medium"),
            "Condition": st.column_config.SelectboxColumn(options=OPERATORS, required=True,
                                                          default="equals", width="medium"),
            "Value": st.column_config.TextColumn(
                help="Dates as 2026-11-30. 'is one of': a, b, c. 'between': a, b.", width="large"),
        },
    )
    return [(r["Column"], r["Condition"], r["Value"]) for _, r in edited.iterrows()]


def measures_editor(columns, key):
    st.markdown("**Measures** (calculated per group; row count if none)")
    empty = pd.DataFrame({"Function": pd.Series([], dtype="object"),
                          "Column": pd.Series([], dtype="object")})
    edited = st.data_editor(
        empty, num_rows="dynamic", hide_index=True, key=key,
        column_config={
            "Function": st.column_config.SelectboxColumn(options=AGGREGATES, required=True, default="COUNT"),
            "Column": st.column_config.SelectboxColumn(options=["*"] + columns, required=True, default="*"),
        },
    )
    out = []
    for _, r in edited.iterrows():
        fn, col = r["Function"], r["Column"]
        if fn and col:
            if col == "*" and fn != "COUNT":
                continue
            out.append((fn, col))
    return out


def main():
    st.title("Data Explorer")
    st.caption("Choose a table and what you want to see; the app writes and runs the query.")

    db, schema, table, info = sidebar_pickers()
    if not table:
        st.info("Pick a schema and a table in the sidebar to start.")
        return

    cols_df = list_columns(db, schema, table)
    columns = cols_df["COLUMN_NAME"].tolist()
    path_col = find_path_column(columns)
    folder_col = next((c for c in columns if c.upper() == FOLDER_COLUMN), None) if path_col else None

    rc = info.get("ROW_COUNT")
    meta = [f"**{schema}.{table}**", str(info.get("TABLE_TYPE", "")).title(),
            f"{len(columns)} columns"]
    if pd.notna(rc):
        meta.append(f"about {int(rc):,} rows")
    meta.append(f"raw file path from `{path_col}`" if path_col else "no raw file path column")
    st.markdown(" · ".join(meta))

    with st.expander("Columns in this table", expanded=False):
        st.dataframe(cols_df, hide_index=True)

    key = f"{schema}.{table}"
    st.subheader("2. Build your view")
    mode = st.radio("Show", ["Rows", "Grouped totals"], horizontal=True, key=f"mode_{key}")
    grouped = mode == "Grouped totals"

    left, right = st.columns([3, 2])
    with left:
        if not grouped:
            default = columns if len(columns) <= 25 else columns[:25]
            select_cols = st.multiselect("Columns to show", columns, default=default, key=f"cols_{key}",
                                         help="Leave empty to show every column.")
            group_cols, measures = [], []
            distinct = st.checkbox("Remove duplicate rows (DISTINCT)", key=f"distinct_{key}")
        else:
            select_cols, distinct = [], False
            group_cols = st.multiselect("Group by", columns, key=f"group_{key}")
            measures = measures_editor(columns, f"measures_{key}")
        filters = filters_editor(columns, f"filters_{key}")

    with right:
        path_in_groups = False
        if grouped and path_col:
            path_in_groups = st.checkbox("Also group by raw file path", key=f"pathgrp_{key}",
                                         help="Gives one row per raw file in each group.")
        if grouped:
            out_cols = list(group_cols) + [
                "ROW_COUNT" if (f == "COUNT" and c == "*") else f"{f.replace(' ', '_')}_{c}"
                for f, c in (measures or [("COUNT", "*")])]
        else:
            out_cols = list(select_cols) or columns
        order_by = st.selectbox("Sort by", ["(none)"] + out_cols, key=f"order_{key}")
        order_desc = st.toggle("Descending", value=True, key=f"desc_{key}")
        limit = st.number_input("Max rows", min_value=1, max_value=MAX_ROWS, value=DEFAULT_ROWS,
                                step=100, key=f"limit_{key}")

    if grouped and not group_cols:
        st.info("Choose at least one column to group by.")
        return

    sql, params, problems, has_path = build_query(
        db, schema, table, columns, path_col, folder_col, select_cols, filters, group_cols,
        measures, distinct, None if order_by == "(none)" else order_by, order_desc, limit,
        path_in_groups,
    )
    for p in problems:
        st.warning(p)

    with st.expander("SQL that will run", expanded=False):
        st.code(sql_for_display(sql, params), language="sql")

    if st.button("Run", type="primary", key=f"run_{key}"):
        st.session_state["last_run"] = (key, sql, tuple(params))

    last = st.session_state.get("last_run")
    if not last or last[0] != key:
        return
    _, run_sql, run_params = last
    if run_sql != sql or list(run_params) != params:
        st.caption("Settings changed since the last run; press Run to refresh.")

    st.subheader("3. Results")
    try:
        with st.spinner("Running query..."):
            df = fetch(run_sql, run_params)
    except Exception as e:
        st.error("The query failed. Check the filters (e.g. a text value on a number column).")
        st.exception(e)
        return

    path_used = path_col and ("__RAW_PATH" in df.columns or (grouped and path_col in df.columns))
    if path_used:
        df = add_raw_paths(df, schema, path_col, folder_col, list_stages(db), grouped)
    n = len(df)
    st.caption(f"{n:,} rows" + (f" (limit {int(limit):,} reached; there may be more)" if n >= limit else ""))
    st.dataframe(df, hide_index=True)
    if path_used:
        st.caption("RAW_FILE_PATH is the object key stored in the table. RAW_FILE_S3_URI adds the "
                   "bucket, taken from SOURCE_FOLDER or the matching Snowflake stage; it's blank "
                   "when no stage matches.")
    elif not path_col:
        st.caption("This table has no raw file path column, so results can't be traced to a raw file.")

    buf = io.StringIO()
    df.to_csv(buf, index=False)
    st.download_button("Download CSV", buf.getvalue(),
                       file_name=f"{table.lower()}_{dt.date.today():%Y%m%d}.csv", mime="text/csv",
                       key=f"csv_{key}", **_no_rerun())


main()
