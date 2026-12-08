"""
Snowflake access for Streamlit in Snowflake (Snowsight).

Inside Snowsight there is no login, .env or connector config: the app runs as its
owner role and gets the active Snowpark session. run_query() keeps the same signature
as lib/integrations/snowflake_engine.run_query, so kpi_utils and pdf_report are
used unchanged.

The local code uses pyformat params (%(name)s). Snowpark binds with qmark (?), so the
query is rewritten here: each %(name)s becomes ? and its value is added in order.
"""

import datetime as dt
import re

import pandas as pd

_PARAM = re.compile(r"%\((\w+)\)s")


def get_session():
    from snowflake.snowpark.context import get_active_session

    return get_active_session()


def _to_qmark(query, params):
    values = []

    def repl(m):
        v = params[m.group(1)]
        if isinstance(v, (dt.date, dt.datetime)):
            v = v.isoformat()
        values.append(v)
        return "?"

    query = _PARAM.sub(repl, query).replace("%%", "%")
    return query, values


def run_query(query: str, params=None, **kwargs) -> pd.DataFrame:
    if kwargs:
        params = dict(params or {})
        params.update(kwargs)
    session = get_session()
    if params:
        query, values = _to_qmark(query, params)
        return session.sql(query, params=values).to_pandas()
    return session.sql(query).to_pandas()
