# Data Explorer (Snowsight Streamlit)

A point-and-click way to look at tables in `DEV_CUSTOMER_DATA` without writing SQL.

## Use it in Snowsight

1. **Projects → Streamlit → + Streamlit App**. Pick a warehouse, and choose a read-only
   role (e.g. `READER`) as the owner. The app runs with the owner's rights.
2. Replace the editor's code with `streamlit_app.py`. No packages to add.
3. Run.

## What people can do

1. **Sidebar:** choose the database (`DEV_CUSTOMER_DATA`), then a schema, then a table
   (with a search box).
2. **Build the view:**
   - **Rows:** pick the columns to show, optionally remove duplicates.
   - **Grouped totals:** pick group-by columns and measures (count, count distinct, sum,
     avg, min, max).
   - **Filters:** equals, contains, starts with, between, is one of, is empty, ...
   - **Sort** and **max rows** (up to 10,000).
3. **Run:** see the results, the SQL that ran (so people can learn from it), and
   download them as CSV.

## Raw file path

About 180 of the ~1,270 tables store the key of the raw file each row came from, in a column
named `RAW_FILENAME`, `SOURCE_FILE`, `S3_FILE`, `SOURCE_FILE_NAME`, `FILENAME`, `FILE_NAME`
or `KEY_PATH`. For those tables every result row gets two extra columns:

| Column | What it is |
|---|---|
| `RAW_FILE_PATH` | The object key exactly as stored, e.g. `cargill_reporting/landing/…/NoonReport_….json` |
| `RAW_FILE_S3_URI` | The full `s3://bucket/key` |

`RAW_FILE_S3_URI` is built by these rules, in order:
1. If the key is already a full `s3://…` URI, use it.
2. If the table has `SOURCE_FOLDER` (the Unifeeder SOF tables), combine folder and file.
3. Otherwise, match the key against the stage URLs in the database, preferring the same
   schema and the longest prefix.
4. Otherwise, if the schema has exactly one stage on a bucket root (not counting unload
   stages), use that bucket.

When none of these apply the URI is left blank. In a sample of 168 tables, 147 resolved
through stage matching alone; the Unifeeder and VMS tables are covered by rules 2 and 4.

Tables without such a column (for example the `REPORTS_MDA` / `OVD_MDA` models) say so
under the results. Their rows can't be traced to a raw file from the table itself.

## Read-only

- The only statements sent are `SELECT` and `SHOW`, and `run_query` refuses anything else.
- Table and column names come from `INFORMATION_SCHEMA` and are quoted.
- Values typed in filters are bound as parameters, never pasted into the SQL.
- There is no free-text SQL box.

## Run locally (optional)

```bash
pip install streamlit pandas "snowflake-connector-python[secure-local-storage]"
streamlit run streamlit_app.py
```

Outside Snowsight the app connects the same way as `snowflake_llm_agent/connection.py`: SSO
in the browser, `READER` role, `ETL_WH_XSMALL`.

To offer more databases, add them to `DATABASES` at the top of the file.
