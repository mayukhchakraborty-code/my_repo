#!/usr/bin/env python3
"""
ZeroNorth Report Editor — Flask backend

Usage:
    pip install -r requirements.txt
    python3 app.py
    Then open http://localhost:5000

SMTP credentials are read from (in priority order):
  1. The request body fields: from_email / password  (sent from the HTML editor form)
  2. .env file / environment variables:  SMTP_USER / SMTP_PASS / SMTP_HOST / SMTP_PORT
"""
import json
import os
import smtplib
from datetime import datetime, timezone
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from flask import Flask, jsonify, render_template, request

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

app = Flask(__name__)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/send-email", methods=["POST"])
def send_email():
    data = request.get_json(force=True, silent=True) or {}
    to_email   = data.get("email", "").strip()
    reports    = data.get("reports", [])   # [{filename: str, content: dict}]

    if not to_email:
        return jsonify({"error": "Recipient email address is required"}), 400
    if not reports:
        return jsonify({"error": "No reports provided"}), 400

    # SMTP credentials: request body overrides .env / environment
    from_email_req = data.get("from_email", "").strip()
    password_req   = data.get("password", "").strip()

    host = os.getenv("SMTP_HOST", "smtp.gmail.com")
    port = int(os.getenv("SMTP_PORT", "587"))
    user = from_email_req or os.getenv("SMTP_USER", "")
    pswd = password_req   or os.getenv("SMTP_PASS", "")
    frm  = from_email_req or os.getenv("SMTP_FROM", user)

    if not user or not pswd:
        return jsonify({"error": (
            "SMTP credentials missing. Either enter your email and password in the "
            "Send Email form, or create a .env file with SMTP_USER and SMTP_PASS. "
            "See .env.example for the template."
        )}), 503

    msg = MIMEMultipart()
    msg["From"]    = frm
    msg["To"]      = to_email
    msg["Subject"] = f"ZeroNorth Reports — {len(reports)} file(s)"
    msg.attach(MIMEText(
        f"Please find attached {len(reports)} ZeroNorth report JSON file(s).\n\n"
        f"Sent via ZeroNorth Report Editor on "
        f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}.",
        "plain",
    ))

    for rep in reports:
        filename = rep.get("filename", "report.json")
        content  = rep.get("content")

        # content is a dict (submission object) — serialise to compact JSON bytes
        if isinstance(content, dict):
            payload = json.dumps(content, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        elif isinstance(content, str):
            payload = content.encode("utf-8")
        else:
            payload = json.dumps(content, ensure_ascii=False).encode("utf-8")

        part = MIMEBase("application", "json")
        part.set_payload(payload)
        encoders.encode_base64(part)
        part.add_header("Content-Disposition", f'attachment; filename="{filename}"')
        msg.attach(part)

    try:
        with smtplib.SMTP(host, port, timeout=15) as srv:
            srv.ehlo()
            srv.starttls()
            srv.login(user, pswd)
            srv.send_message(msg)
    except smtplib.SMTPAuthenticationError:
        return jsonify({"error": (
            "SMTP authentication failed. Check your email and password. "
            "For Gmail, use an App Password (not your account password)."
        )}), 401
    except Exception as exc:
        return jsonify({"error": f"SMTP error: {exc}"}), 500

    return jsonify({"success": True, "count": len(reports)})


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    print(f"\n  ZeroNorth Report Editor → http://localhost:{port}\n")
    app.run(debug=False, port=port)
