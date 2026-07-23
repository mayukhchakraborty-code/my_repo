"""
DNV Error Dashboard — Flask backend
Supports Snowflake login via: External Browser (SSO), Key Pair, or Password.
"""

import os
import threading
from datetime import datetime
from functools import wraps
from cryptography.hazmat.primitives.serialization import load_pem_private_key

from flask import Flask, render_template, jsonify, request, session, redirect, url_for
from flask_cors import CORS
from dotenv import load_dotenv
import snowflake.connector

load_dotenv()

app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "dev-secret-change-me")
CORS(app)

# ---------------------------------------------------------------------------
# Module-level Snowflake connection (single-user local app)
# ---------------------------------------------------------------------------
_sf_conn = None
_sf_lock = threading.Lock()

QUERY = """
    SELECT
        ERROR_ID,
        FILENAME,
        INGESTION_TIME::DATE::VARCHAR         AS INGESTION_TIME,
        DATASET_ID,
        DATASET,
        CHECK_GROUP,
        CHECK_NAME,
        CHECK_NUMBER,
        DETAILS,
        EVENT_NAME,
        EVENT_DATETIME::VARCHAR               AS EVENT_DATETIME,
        IMO,
        LAST_UPDATED::DATE::VARCHAR           AS LAST_UPDATED,
        LEG_END_DATETIME::DATE::VARCHAR       AS LEG_END_DATETIME,
        LEG_ID,
        LEG_MODE,
        LEG_START_DATETIME::DATE::VARCHAR     AS LEG_START_DATETIME,
        LEG_TYPE,
        PERIOD_END_DATE::VARCHAR              AS PERIOD_END_DATE,
        PERIOD_START_DATE::VARCHAR            AS PERIOD_START_DATE,
        PORT_FROM_CODE,
        PORT_TO_CODE,
        RECOMMENDATION,
        SEVERITY,
        VESSEL_NAME,
        YEAR,
        CUSTOMER_NAME,
        SHARED_BY,
        DNV_STATUS,
        VOYAGE_NR,
        SOURCE_ID,
        REPORT_ID,
        SOURCE_DATETIME::VARCHAR              AS SOURCE_DATETIME
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors
    ORDER BY last_updated DESC
"""


# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------

def login_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("logged_in"):
            if request.path.startswith("/api/"):
                return jsonify({"success": False, "error": "Not authenticated", "redirect": "/login"}), 401
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return decorated


def _normalize_account(raw: str) -> str:
    """Strip common mistakes: full URLs, trailing .snowflakecomputing.com, whitespace."""
    acct = raw.strip()
    # e.g. https://xy12345.us-east-1.snowflakecomputing.com/...
    for prefix in ("https://", "http://"):
        if acct.lower().startswith(prefix):
            acct = acct[len(prefix):]
    # strip trailing path
    acct = acct.split("/")[0]
    # strip .snowflakecomputing.com suffix if pasted in full
    suffix = ".snowflakecomputing.com"
    if acct.lower().endswith(suffix):
        acct = acct[: -len(suffix)]
    return acct


def build_connection(params: dict):
    """
    Build a Snowflake connection from login params.
    params keys: account, user, warehouse, database, schema, role,
                 auth_method, password, private_key_path, private_key_passphrase
    """
    auth = params.get("auth_method", "externalbrowser")
    base = dict(
        account=_normalize_account(params["account"]),
        user=params["user"],
        warehouse=params.get("warehouse", ""),
        database=params.get("database", "PROD_CUSTOMER_DATA"),
        schema=params.get("schema", "DNV_INTEGRATION"),
        role="READER",
        login_timeout=120,
    )

    if auth == "externalbrowser":
        base["authenticator"] = "externalbrowser"

    elif auth == "keypair":
        pk_path = params.get("private_key_path", "").strip()
        pk_pass = params.get("private_key_passphrase", "").strip().encode() or None
        with open(pk_path, "rb") as f:
            pk_bytes = f.read()
        private_key = load_pem_private_key(pk_bytes, password=pk_pass)
        from cryptography.hazmat.primitives.serialization import (
            Encoding, PrivateFormat, NoEncryption
        )
        base["private_key"] = private_key.private_bytes(
            encoding=Encoding.DER,
            format=PrivateFormat.PKCS8,
            encryption_algorithm=NoEncryption(),
        )

    elif auth == "password":
        base["password"] = params.get("password", "")

    return snowflake.connector.connect(**base)


def is_connection_alive(conn) -> bool:
    try:
        conn.cursor().execute("SELECT 1")
        return True
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Routes — Auth
# ---------------------------------------------------------------------------

@app.route("/login", methods=["GET"])
def login():
    if session.get("logged_in"):
        return redirect(url_for("index"))
    return render_template("login.html")


@app.route("/api/login", methods=["POST"])
def api_login():
    global _sf_conn
    data = request.get_json(force=True)

    required = ["account", "user"]
    missing = [k for k in required if not data.get(k, "").strip()]
    if missing:
        return jsonify({"success": False, "error": f"Missing required fields: {', '.join(missing)}"}), 400

    try:
        conn = build_connection(data)
        # Quick ping
        cur = conn.cursor()
        cur.execute("SELECT CURRENT_USER(), CURRENT_WAREHOUSE(), CURRENT_DATABASE()")
        row = cur.fetchone()
        sf_user, sf_warehouse, sf_db = row[0], row[1], row[2]

        with _sf_lock:
            if _sf_conn:
                try:
                    _sf_conn.close()
                except Exception:
                    pass
            _sf_conn = conn

        session["logged_in"] = True
        session["sf_user"] = sf_user
        session["sf_warehouse"] = sf_warehouse or data.get("warehouse", "")
        session["sf_database"] = sf_db or data.get("database", "PROD_CUSTOMER_DATA")
        session["auth_method"] = data.get("auth_method", "externalbrowser")
        # Store non-sensitive params for reconnect
        session["sf_params"] = {k: v for k, v in data.items() if k not in ("password", "private_key_passphrase")}

        return jsonify({
            "success": True,
            "user": sf_user,
            "warehouse": sf_warehouse,
            "database": sf_db,
        })

    except FileNotFoundError as e:
        return jsonify({"success": False, "error": f"Private key file not found: {e}"}), 400
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 401


@app.route("/api/logout", methods=["POST"])
def api_logout():
    global _sf_conn
    with _sf_lock:
        if _sf_conn:
            try:
                _sf_conn.close()
            except Exception:
                pass
            _sf_conn = None
    session.clear()
    return jsonify({"success": True})


# ---------------------------------------------------------------------------
# Routes — Dashboard
# ---------------------------------------------------------------------------

@app.route("/")
@login_required
def index():
    return render_template("index.html",
                           sf_user=session.get("sf_user", ""),
                           sf_warehouse=session.get("sf_warehouse", ""),
                           sf_database=session.get("sf_database", ""))


@app.route("/api/errors")
@login_required
def api_errors():
    global _sf_conn
    with _sf_lock:
        conn = _sf_conn

    if not conn or not is_connection_alive(conn):
        session.clear()
        return jsonify({"success": False, "error": "Snowflake session expired. Please log in again.", "expired": True}), 401

    try:
        cur = conn.cursor()
        cur.execute(QUERY)
        columns = [col[0] for col in cur.description]
        rows = []
        for row in cur.fetchall():
            d = dict(zip(columns, row))
            if d.get("DETAILS"):
                d["DETAILS"] = (d["DETAILS"] or "")[:600]
            rows.append(d)
        return jsonify({
            "success": True,
            "count": len(rows),
            "fetched_at": datetime.utcnow().isoformat() + "Z",
            "data": rows,
        })
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@app.route("/api/health")
@login_required
def health():
    global _sf_conn
    with _sf_lock:
        conn = _sf_conn
    try:
        cur = conn.cursor()
        cur.execute("SELECT CURRENT_TIMESTAMP(), CURRENT_USER(), CURRENT_WAREHOUSE()")
        row = cur.fetchone()
        return jsonify({"status": "ok", "snowflake_time": str(row[0]), "user": row[1], "warehouse": row[2]})
    except Exception as e:
        return jsonify({"status": "error", "detail": str(e)}), 500


# ---------------------------------------------------------------------------
# Dev server
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = int(os.getenv("PORT", 5001))
    print(f"\n  DNV Error Dashboard  →  http://localhost:{port}\n")
    app.run(debug=False, use_reloader=False, host="0.0.0.0", port=port)
