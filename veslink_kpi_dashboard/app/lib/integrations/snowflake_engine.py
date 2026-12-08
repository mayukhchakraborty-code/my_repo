import json
import os

import pandas as pd
import snowflake.connector
import streamlit as st
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv

load_dotenv()

authenticator = os.environ.get("SNOWFLAKE_AUTHENTICATOR", None)
credentials = json.loads(os.environ.get("SNOWFLAKE_CREDENTIALS", "{}"))

config = {
    "user": credentials.get("username"),
    "account": credentials.get("account"),
    "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE"),
    "database": os.environ.get("SNOWFLAKE_DATABASE"),
    "schema": os.environ.get("SNOWFLAKE_SCHEMA"),
    "session_parameters": {
        "QUERY_TAG": os.environ.get("SNOWFLAKE_QUERY_TAG"),
    },
}

if authenticator:
    config["authenticator"] = authenticator
elif credentials.get("private_key"):
    config["private_key"] = serialization.load_pem_private_key(
        credentials.get("private_key").encode(),
        password=None,
        backend=default_backend(),
    ).private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


@st.cache_resource
def init_connection():
    return snowflake.connector.connect(**config, client_session_keep_alive=True)


def run_query(query: str, params=None, **kwargs) -> pd.DataFrame:
    if kwargs:
        params = params or {}
        assert isinstance(params, dict)
        params.update(kwargs)
    if conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            try:
                return cur.fetch_pandas_all()
            except Exception:
                columns = [desc[0] for desc in cur.description]
                data = cur.fetchall()
                return pd.DataFrame(data, columns=columns)
    else:
        return pd.DataFrame()


def test():
    with conn.cursor() as cur:
        results = cur.execute("select current_version()").fetchone()
    return results[0]


def insert_record(query: str):
    if conn:
        with conn.cursor() as cur:
            cur.execute(query)
            return ""
    else:
        return pd.DataFrame()


conn = init_connection()
