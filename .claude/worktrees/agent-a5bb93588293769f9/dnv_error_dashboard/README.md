# DNV Error Dashboard

A local Flask + Snowflake dashboard for monitoring and triaging DNV data quality errors.

---

## Setup

### 1. Create a virtual environment
```bash
cd "My Repo/dnv_error_dashboard"
python3 -m venv venv
source venv/bin/activate        # Mac/Linux
# venv\Scripts\activate         # Windows
```

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Configure Snowflake credentials
```bash
cp .env.example .env
```
Open `.env` and fill in:
```
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_WAREHOUSE=your_warehouse
SNOWFLAKE_DATABASE=PROD_CUSTOMER_DATA
SNOWFLAKE_SCHEMA=DNV_INTEGRATION
SNOWFLAKE_ROLE=your_role
```

> **Tip:** Your Snowflake account identifier looks like `xy12345.us-east-1`  
> or `orgname-accountname` for newer accounts.

### 4. Run locally
```bash
python app.py
```
Open **http://localhost:5000** in your browser.

---

## API Endpoints

| Endpoint | Description |
|---|---|
| `GET /` | Dashboard UI |
| `GET /api/errors` | Returns all DNV errors as JSON from Snowflake |
| `GET /api/health` | Tests Snowflake connectivity |

---

## Snowflake Query
```sql
SELECT * FROM prod_customer_data.dnv_integration.enriched_dnv_errors
ORDER BY last_updated DESC
```

---

## Project Structure
```
dnv_error_dashboard/
├── app.py              ← Flask app + Snowflake connector
├── requirements.txt    ← Python dependencies
├── .env.example        ← Credentials template (copy to .env)
├── .gitignore
├── README.md
└── templates/
    └── index.html      ← Dashboard UI (fetches from /api/errors)
```

---

## Deploying Later
This app is ready to deploy to:
- **Railway** — push the repo, set env vars in dashboard
- **Heroku** — `heroku create`, `git push heroku main`, set config vars
- **AWS/GCP/Azure** — containerise with Docker (Dockerfile not included yet)

Add a `Procfile` for Heroku:
```
web: gunicorn app:app
```
And add `gunicorn` to `requirements.txt`.
