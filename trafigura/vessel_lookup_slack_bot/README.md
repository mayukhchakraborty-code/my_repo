# Trafigura Vessel Lookup — Slack Bot

Run `/vessel-lookup` in Slack, share a CSV, and get it back with **Vessel
Name** and **IMO** appended as the last two columns — matched from the
Veslink fleet API.

## About the credentials you have vs. what this needs

You mentioned having a **Client ID**, **Client Secret**, and **Verification
Token**. Those matter for the OAuth "Add to Slack" install flow (used when
distributing an app to *other* workspaces) and for the legacy way of
verifying incoming HTTP requests. This bot doesn't need either:

- It's a single-workspace internal tool, installed once via the "Install to
  Workspace" button on your app's page — no OAuth code to write.
- It runs over **Socket Mode** (an outbound connection from the bot to
  Slack), so there's no public Request URL and nothing for a Verification
  Token or Signing Secret to check.

What it actually needs, both generated on your app's page at
**api.slack.com/apps**:

- **`SLACK_BOT_TOKEN`** (starts `xoxb-`) — from *OAuth & Permissions*, after
  you add the scopes below and install the app.
- **`SLACK_APP_TOKEN`** (starts `xapp-`) — from *Socket Mode*, generate an
  app-level token with the `connections:write` scope (this also switches
  Socket Mode on for the app).

## One-time Slack app configuration

On your app's page at api.slack.com/apps:

1. **Socket Mode** → turn it on, generate an app-level token with
   `connections:write` → this is `SLACK_APP_TOKEN`.
2. **OAuth & Permissions** → add these Bot Token Scopes:
   - `commands`
   - `chat:write`
   - `files:read`
   - `files:write`
   Then install (or reinstall) the app to your workspace → copy the **Bot
   User OAuth Token** → this is `SLACK_BOT_TOKEN`.
3. **Slash Commands** → create `/vessel-lookup`. Socket Mode apps don't call
   out to a Request URL, so any placeholder value Slack requires in that
   field is fine.
4. **Event Subscriptions** → turn it on, subscribe to the bot event
   `file_shared`.
5. Invite the bot to whichever channels it should work in (`/invite
   @YourBotName`), or just DM it directly — DMs don't need an invite.

## Local setup

```bash
cd vessel_lookup_slack_bot
python3 -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

Fill in `.env`:
- `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` — from the steps above.
- `ADMIN_SLACK_USER_IDS` — comma-separated Slack user IDs allowed to use this
  tool (find yours via your Slack profile → **More** → **Copy member ID**).
  This is the "admin only" gate: anyone else who types `/vessel-lookup` gets
  a polite refusal, and the bot won't process files from them either.
- `VESLINK_API_TOKEN`, `FLEET_CODE` — already filled in with what you gave me
  earlier (fleet `TRAF`). Treat this file as a secret regardless — see below.

Run it:

```bash
python slack_bot.py
```

Leave it running (on your machine, or wherever you'd normally run a
long-lived process) — Socket Mode needs the connection to stay open to
receive commands and events.

## Using it

1. In Slack, run `/vessel-lookup` (optionally `/vessel-lookup refresh` to
   force-refresh the cached vessel list instead of using the 30-minute
   cache).
2. You'll get a reply only you can see, asking you to share a CSV there
   within 10 minutes.
3. Share the CSV (drag it into the message box, or the paperclip/upload
   icon) in that same channel or DM.
4. The bot replies with match stats and the processed CSV attached — the
   original file with `Vessel Name` and `IMO` appended as the last two
   columns. Unmatched vessel codes are listed and left blank in those rows.

## Sharing this folder with teammates

Safe to share: `slack_bot.py`, `vessel_lookup.py`, `requirements.txt`,
`.env.example`, `README.md`.

**Never share or commit `.env`** — it holds live Slack tokens and the
Veslink API token. `.gitignore` already excludes it. Each admin running
their own copy of the bot should use their own `.env`; more commonly, only
one person needs to actually run this process, since the Slack workspace
is shared — teammates just need to be added to `ADMIN_SLACK_USER_IDS` to use
the already-running bot.

## A note on "admin only"

The `ADMIN_SLACK_USER_IDS` check is enforced in this bot's own code, not by
Slack — anyone in the workspace can technically *type* the slash command,
but non-admins get refused and their file shares are ignored. That's a
reasonable bar for an internal team tool; it isn't a substitute for keeping
`.env` private, since whoever holds the bot token or Veslink token could
otherwise call those APIs directly outside of Slack entirely.
