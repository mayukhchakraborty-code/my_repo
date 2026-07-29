"""
Trafigura Vessel Lookup — Slack bot.

Flow:
  1. An authorized admin runs /vessel-lookup in a channel or DM with the bot.
  2. The bot replies (ephemeral, visible only to them) asking them to share a
     CSV there within the next few minutes.
  3. When they share a .csv file, the bot downloads it, matches each row's
     Vessel Code against the Veslink fleet API, and replies with the CSV
     with Vessel Name + IMO appended as the last two columns.

Runs over Socket Mode: the bot opens an outbound connection to Slack, so it
needs no public URL. The Veslink API call happens here, server-side — the
API has no CORS headers, so a browser could never call it directly, and this
also keeps the Veslink token and Slack tokens out of anything Slack itself
or channel members can see.

Run with:
    python slack_bot.py
"""

import logging
import os
import time

import requests
from dotenv import load_dotenv
from slack_bolt import App
from slack_bolt.adapter.socket_mode import SocketModeHandler

from vessel_lookup import LookupError, process_csv_bytes

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("vessel_lookup_bot")


def require_env(name):
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} is not set. Copy .env.example to .env and fill it in.")
    return value


SLACK_BOT_TOKEN = require_env("SLACK_BOT_TOKEN")
SLACK_APP_TOKEN = require_env("SLACK_APP_TOKEN")
VESLINK_API_TOKEN = require_env("VESLINK_API_TOKEN")
FLEET_CODE = os.environ.get("FLEET_CODE", "TRAF")

ADMIN_USER_IDS = {
    u.strip() for u in os.environ.get("ADMIN_SLACK_USER_IDS", "").split(",") if u.strip()
}
if not ADMIN_USER_IDS:
    raise RuntimeError(
        "ADMIN_SLACK_USER_IDS is empty — set it to a comma-separated list of Slack "
        "user IDs (e.g. U0123ABC456) allowed to use this tool, or anyone in the "
        "workspace could run it."
    )

PENDING_TTL_SECONDS = 10 * 60
UNMATCHED_PREVIEW_LIMIT = 25

app = App(token=SLACK_BOT_TOKEN)

# (user_id, channel_id) -> {"expires_at": epoch_seconds, "force_refresh": bool}
_pending_uploads = {}


def is_authorized(user_id):
    return user_id in ADMIN_USER_IDS


@app.command("/vessel-lookup")
def handle_vessel_lookup_command(ack, body, respond):
    ack()
    user_id = body["user_id"]
    channel_id = body["channel_id"]

    if not is_authorized(user_id):
        respond(
            response_type="ephemeral",
            text="Sorry, this tool is restricted to admins. Ask an admin if you need access.",
        )
        return

    force_refresh = "refresh" in body.get("text", "").strip().lower()
    _pending_uploads[(user_id, channel_id)] = {
        "expires_at": time.time() + PENDING_TTL_SECONDS,
        "force_refresh": force_refresh,
    }

    minutes = PENDING_TTL_SECONDS // 60
    note = " (vessel list cache will be refreshed)" if force_refresh else ""
    respond(
        response_type="ephemeral",
        text=(
            f"Share your CSV right here within the next {minutes} minutes and I'll reply "
            f"with Vessel Name + IMO added as the last two columns{note}."
        ),
    )


@app.event("file_shared")
def handle_file_shared(event, client, logger):
    user_id = event.get("user_id")
    channel_id = event.get("channel_id")
    file_id = event.get("file_id")

    session = _pending_uploads.get((user_id, channel_id))
    if not session or time.time() > session["expires_at"]:
        return  # nobody asked us to expect a file from this person here

    if not is_authorized(user_id):
        return

    try:
        file_obj = client.files_info(file=file_id)["file"]
    except Exception:
        logger.exception("files_info failed for file_id=%s", file_id)
        return

    filename = file_obj.get("name") or "upload.csv"
    filetype = file_obj.get("filetype", "")
    if filetype != "csv" and not filename.lower().endswith(".csv"):
        client.chat_postEphemeral(
            channel=channel_id,
            user=user_id,
            text=f"'{filename}' doesn't look like a CSV, so I'm skipping it. I only process .csv files.",
        )
        return

    download_url = file_obj.get("url_private_download") or file_obj.get("url_private")
    if not download_url:
        client.chat_postEphemeral(
            channel=channel_id, user=user_id, text="Couldn't find a download URL for that file."
        )
        return

    try:
        resp = requests.get(
            download_url,
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            timeout=30,
        )
        resp.raise_for_status()
    except requests.RequestException as exc:
        client.chat_postEphemeral(
            channel=channel_id, user=user_id, text=f"Couldn't download that file from Slack: {exc}"
        )
        return

    try:
        output_bytes, stats = process_csv_bytes(
            resp.content, VESLINK_API_TOKEN, FLEET_CODE, force_refresh=session["force_refresh"]
        )
    except LookupError as exc:
        client.chat_postEphemeral(channel=channel_id, user=user_id, text=f"Couldn't process that file: {exc}")
        return
    except requests.RequestException as exc:
        client.chat_postEphemeral(channel=channel_id, user=user_id, text=f"Veslink API error: {exc}")
        return

    summary = f"Processed *{filename}* — {stats['matched']}/{stats['total_rows']} vessel codes matched."
    if stats["unmatched_codes"]:
        shown = stats["unmatched_codes"][:UNMATCHED_PREVIEW_LIMIT]
        summary += f"\nNo match for: {', '.join(shown)}"
        remaining = len(stats["unmatched_codes"]) - len(shown)
        if remaining > 0:
            summary += f" (+{remaining} more)"

    base_name = filename.rsplit(".", 1)[0] if "." in filename else filename
    out_name = f"{base_name}_with_vessel_lookup.csv"

    client.files_upload_v2(
        channel=channel_id,
        filename=out_name,
        file=output_bytes,
        initial_comment=summary,
    )

    _pending_uploads.pop((user_id, channel_id), None)


if __name__ == "__main__":
    SocketModeHandler(app, SLACK_APP_TOKEN).start()
