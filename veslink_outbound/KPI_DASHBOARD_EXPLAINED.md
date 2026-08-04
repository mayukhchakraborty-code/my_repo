# The KPI Dashboard, explained simply

This is a plain-language walkthrough of the "KPI Dashboard" tab in
`streamlit_app_v2.py` — what it's tracking, where the numbers come from, and
exactly how each one is calculated. No SQL knowledge needed to read this.

It was built for [ONB-2821](https://linear.app/zeronorth/issue/ONB-2821/dashboardingactions-for-veslink-outbound-errors),
based on the KPIs Nicholas Wright asked for in his last comment on that
ticket.

---

## 1. The big picture: what happens to a report?

Every vessel report we want to get into Veslink goes through two steps:

```
Raw report  →  Step 1: Build the form  →  Step 2: Send it to Veslink  →  Done
```

**Step 1 — Build the form.** We take the raw report data and turn it into
the XML format Veslink expects. This step can end in one of three ways:

- ✅ **Built cleanly** — no problems.
- ⚠️ **Built, but with a warning** — it's usable, but something looked off
  (e.g. a data quirk was auto-corrected) and got flagged.
- ❌ **Didn't build at all** — and this splits into two very different
  cases:
  - **Blocked on purpose** — a business rule said "not yet" (e.g. the
    vessel isn't marked active in Veslink yet, or a required date like an
    ETA hasn't been entered). Nothing is broken; the system is just being
    careful.
  - **Genuinely failed** — a real problem (a bug, missing reference data
    like an unrecognized cargo name, a connection timeout, bad XML).

**Step 2 — Send it to Veslink.** Only reports that made it past Step 1 get
here. Veslink either accepts it cleanly, or accepts it while flagging a
concern (e.g. "this fuel type isn't recognized for this vessel, so we
dropped it").

If anything goes wrong at either step, we often fix the underlying issue and
**send the same report again**. That's called a **resubmission** — same
vessel, same reference number, sent more than once.

---

## 2. Where the data actually comes from

There are two tables. Their *names* are a little misleading — during
this build, we initially matched columns to tables based on how their names
read, got a `SQL compilation error: invalid identifier`, and had to run
`desc table` against the real tables to get the actual column layout. So
this is confirmed, not assumed:

| Table name | What it actually tracks | Key columns |
|---|---|---|
| `veslink_submit` | **Step 1** — every attempt to build the form | `SUCCESS` (true/false), `MESSAGE`, `FORMERRORS` |
| `raw_reports_flattened_bookkeeping` | **Step 2** — every attempt to send to Veslink | `STATUS` (`ok` or `error:<reason>`), `EXTERNAL_MESSAGE_ID` |

Both tables have one row per **attempt**, tagged with `TENANT`, `IMO`,
`REFERENCE_ID`, and a timestamp. If the same `(tenant, imo, reference_id)`
appears more than once, that's a resubmission — the report was sent again.

---

## 3. Each KPI, in plain language

### 📨 Number of Submissions
**What it is:** how many times we tried to send a report to Veslink in the
selected period.
**How it's worked out:** just a row count of `raw_reports_flattened_bookkeeping`
(Step 2's table) for that week/month.

### ❌ Failures (excl. blocked) / % Failures
**What it is:** reports that didn't make it past Step 1 **for a real
reason** — not because we intentionally held them back.
**How it's worked out:** count rows in `veslink_submit` where
`SUCCESS = false`, then subtract the ones we classify as "Blocked" (see
below). The percentage divides that by the total number of Step 1 attempts
in the period.

### 🚧 Blocked reports / % Blocked
**What it is:** reports that didn't make it past Step 1 **on purpose** — a
business rule said "not yet."
**How it's worked out:** there's no dedicated "this was blocked" flag in
the data, so we recognize it by matching the failure message text against a
short list:
- "must have an ETA specified"
- "no longer active in Veslink"
- "cannot be submitted before"
- "cannot be accepted before arrival"

Any `SUCCESS = false` row whose message matches one of these counts as
**Blocked**; everything else counts as a genuine **Failure**. This list
lives near the top of `streamlit_app_v2.py` as `BLOCKED_MESSAGE_PATTERNS`
and can be edited directly — the dashboard has a "How Blocked vs Failure is
decided" section at the bottom that shows every observed failure message
and which bucket it landed in, so this can be double-checked and corrected
without touching any SQL.

### ⚠️ Sent, but flagged / % Sent, but flagged
**What it is:** reports Veslink accepted, but flagged a concern on.
**How it's worked out:** count rows in `raw_reports_flattened_bookkeeping`
where `STATUS` starts with `error:` — importantly, these rows still have an
`EXTERNAL_MESSAGE_ID`, meaning Veslink *did* accept the report; it just
came with a warning attached (e.g. "fuel type not recognized, dropped from
the report"). Divided by total submissions for the %.

### 🔁 Resubmitted reports / % Resubmitted
**What it is:** reports that were sent more than once — same vessel, same
reference number.
**How it's worked out:** group `raw_reports_flattened_bookkeeping` rows by
`(tenant, imo, reference_id)`. If a group has more than one row, every row
after the first counts as a resubmission event. The % divides resubmission
events by total submissions.

### ⏱️ Average time to fix & resend
**What it is:** on average, how long between a report's *first* attempt and
its *most recent* attempt, for reports sent more than once.
**How it's worked out:** for every `(tenant, imo, reference_id)` group with
more than one row, take (latest submission date − first submission date).
Average that across all such groups. This isn't split by week/month — a
report's journey can span several weeks, so it's shown as one overall
number for whatever date range is selected.

---

## 4. "Needs attention right now" — the resubmission-aware part

This is the section that answers: *if a report errored before but was
fixed and resent successfully, should it still count as broken?* — No.

Here's the trick: for every report, we only look at its **most recent**
attempt (by the `UPDATED_AT` timestamp), and ignore everything before it.

- If a report failed once, then was resubmitted and the **new** attempt is
  clean → it does **not** show up here. It's fixed.
- If a report failed and hasn't been fixed yet (no resubmission, or the
  resubmission also failed) → it **does** show up here.

This is done with a small piece of SQL logic (not a new database table or
anything permanent — just a way of asking "give me only the latest row per
report" at the moment the dashboard runs the query). Two lists are shown:

- **Form/transform issues** — reports whose latest Step 1 attempt is still
  Blocked, Failed, or Sent-with-a-warning.
- **Veslink submission errors** — reports whose latest Step 2 attempt still
  has `STATUS` starting with `error:`.

Each row shows the actual error text (not just a count), the first time it
was attempted, the most recent attempt time, and how many times it's been
tried — so it's not just "12 errors," it's "here are the 12 reports, here's
what's wrong with each one, and here's the exact message."

One detail worth knowing: for the "Sent, but flagged" Step-1 case, the
generic `MESSAGE` field just says "Form Submitted with Errors" — it doesn't
say *what* the warning was. The real detail lives in a separate field
(`FORMERRORS`). The dashboard shows whichever one actually has the useful
text.

---

## 5. Two different kinds of numbers on this page — don't mix them up

- **"Summary" and "Activity over time" (top charts)** — these describe
  *history*. If 10 reports failed last Tuesday, they count toward last
  Tuesday's numbers forever, even if 9 of them were fixed by Thursday.
  This answers "how much trouble did we have, and when?"
- **"Needs attention right now"** — this describes *today*. It only shows
  what's currently unresolved, using each report's latest attempt. This
  answers "what's still broken, that someone should look at?"

Both are useful for different reasons — the first shows trends over time,
the second is an actionable to-do list.

---

## 6. What's a judgment call, not a hard fact

- The **Blocked vs. Failure** split is based on matching text in error
  messages, since there's no dedicated flag for it. It's a short, editable
  list — if Nicholas or anyone else disagrees with how a specific message
  was classified, it's a one-line change, not a database change.
- Everything here reads from the two existing tables as-is. Nothing was
  changed, added, or written back to them — this dashboard only ever runs
  `SELECT` queries.
- This hasn't been tested against a live Snowflake connection from this
  side (no direct database access here) — the column names and types were
  confirmed via `desc table` output, and the query logic was dry-run tested
  for correct SQL text, but the first real run in Snowsight is the real
  test.
