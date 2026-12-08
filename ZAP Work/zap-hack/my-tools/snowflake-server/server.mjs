// ZAP tool server for Snowflake (read-only). Start with: npm start
// Exposes an OpenAPI spec; ZAP turns each operation into a tool named snowflake_<operationId>:
//   snowflake_listDatabases / listSchemas / listTables -> discover what exists

//   snowflake_runQuery    -> run one SELECT and return rows
//
// Credentials come ONLY from environment variables (see .env.example). Nothing is hard-coded.
// The server starts without credentials; Snowflake is contacted lazily on the first tool call.

import http from "node:http";
import snowflake from "snowflake-sdk";
import { checkSql, clampRows, MAX_ROWS_CAP } from "./guard.mjs";

const PORT = Number(process.env.PORT ?? 9001);
const env = (k) => process.env[k]?.trim() || undefined;

const cfg = {
  account: env("SNOWFLAKE_ACCOUNT"),
  username: env("SNOWFLAKE_USER"),
  role: env("SNOWFLAKE_ROLE"),
  warehouse: env("SNOWFLAKE_WAREHOUSE"),
  database: env("SNOWFLAKE_DATABASE"),
  schema: env("SNOWFLAKE_SCHEMA"),
};

function authOptions() {
  if (env("SNOWFLAKE_PRIVATE_KEY_PATH")) {
    return {
      authenticator: "SNOWFLAKE_JWT",
      privateKeyPath: env("SNOWFLAKE_PRIVATE_KEY_PATH"),
      privateKeyPass: env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    };
  }
  if (env("SNOWFLAKE_PASSWORD")) return { password: env("SNOWFLAKE_PASSWORD") };
  // Default: SSO in your browser (opens a browser window on first use).
  return { authenticator: "EXTERNALBROWSER" };
}

let connPromise;
function getConnection() {
  const missing = ["account", "username", "warehouse"].filter((k) => !cfg[k]);
  if (missing.length) {
    throw new Error(
      `Snowflake is not configured. Set env vars for: ${missing
        .map((m) => "SNOWFLAKE_" + (m === "username" ? "USER" : m.toUpperCase()))
        .join(", ")}`,
    );
  }
  connPromise ??= new Promise((resolve, reject) => {
    const conn = snowflake.createConnection({ ...cfg, ...authOptions() });
    const done = (err, c) => {
      if (err) {
        connPromise = undefined;
        return reject(err);
      }
      c.execute({
        sqlText: "ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 60, QUERY_TAG = 'zap-local-tool'",
        complete: (e) => (e ? reject(e) : resolve(c)),
      });
    };
    if (authOptions().authenticator === "EXTERNALBROWSER") conn.connectAsync(done);
    else conn.connect(done);
  });
  return connPromise;
}

async function exec(sqlText, binds = []) {
  const conn = await getConnection();
  return new Promise((resolve, reject) =>
    conn.execute({
      sqlText,
      binds,
      complete: (err, stmt, rows) =>
        err ? reject(err) : resolve({ rows: rows ?? [], columns: stmt.getColumns().map((c) => c.getName()) }),
    }),
  );
}

// ---- operations ---------------------------------------------------------------------------

const IDENT = /^[A-Za-z0-9_$]{1,255}$/;
function ident(name, label) {
  if (typeof name !== "string" || !IDENT.test(name)) throw badRequest(`invalid ${label}: use letters, digits, _ or $ only`);
  return name.toUpperCase();
}
function badRequest(msg) {
  const e = new Error(msg);
  e.status = 400;
  return e;
}

async function listDatabases() {
  const { rows } = await exec("SHOW DATABASES");
  const names = rows.map((r) => r.name).filter((n) => !n.startsWith("DROPPED_USER$")).sort();
  return { databases: names };
}

async function listSchemas({ database }) {
  const db = ident(database ?? cfg.database, "database");
  const { rows } = await exec(
    `SELECT schema_name FROM ${db}.information_schema.schemata WHERE schema_name <> 'INFORMATION_SCHEMA' ORDER BY 1`,
  );
  return { database: db, schemas: rows.map((r) => r.SCHEMA_NAME) };
}

async function listTables({ database, schema }) {
  const db = ident(database ?? cfg.database, "database");
  const sch = ident(schema ?? cfg.schema, "schema");
  const { rows } = await exec(
    `SELECT table_name, column_name, data_type
       FROM ${db}.information_schema.columns
      WHERE table_schema = ?
      ORDER BY table_name, ordinal_position
      LIMIT 5000`,
    [sch],
  );
  const tables = new Map();
  for (const r of rows) {
    const t = tables.get(r.TABLE_NAME) ?? { name: r.TABLE_NAME, columns: [] };
    t.columns.push({ name: r.COLUMN_NAME, type: r.DATA_TYPE });
    tables.set(r.TABLE_NAME, t);
  }
  return { database: db, schema: sch, tables: [...tables.values()] };
}

async function runQuery({ sql, maxRows }) {
  const checked = checkSql(sql);
  if (!checked.ok) return { status: 400, body: { error: checked.reason } };
  const limit = clampRows(maxRows);
  // Wrapping enforces a row cap no matter what the model wrote.
  const { rows, columns } = await exec(`SELECT * FROM (${checked.sql}) LIMIT ${limit}`);
  return { status: 200, body: { columns, rowCount: rows.length, truncatedAtMaxRows: rows.length === limit, rows } };
}

// ---- OpenAPI ------------------------------------------------------------------------------

const openapi = {
  openapi: "3.0.3",
  info: { title: "Snowflake (read-only)", version: "1.0.0" },
  // ZAP only exposes operations that are opted in: root-level enabled=true turns on all of them.
  "x-zap": { enabled: true },
  paths: {
    "/databases": {
      get: {
        operationId: "listDatabases",
        summary: "List the Snowflake databases you can see. Start here, then call listSchemas and listTables.",
        responses: {
          200: {
            description: "Database names",
            content: { "application/json": { schema: { type: "object", properties: { databases: { type: "array", items: { type: "string" } } } } } },
          },
        },
      },
    },
    "/schemas": {
      get: {
        operationId: "listSchemas",
        summary: "List the schemas in one database.",
        parameters: [{ name: "database", in: "query", required: true, schema: { type: "string" } }],
        responses: {
          200: {
            description: "Schema names",
            content: {
              "application/json": {
                schema: { type: "object", properties: { database: { type: "string" }, schemas: { type: "array", items: { type: "string" } } } },
              },
            },
          },
        },
      },
    },
    "/tables": {
      get: {
        operationId: "listTables",
        summary: "List the tables and columns in one schema. Call this before writing SQL so column names are correct.",
        parameters: [
          { name: "database", in: "query", required: true, schema: { type: "string" } },
          { name: "schema", in: "query", required: true, schema: { type: "string" } },
        ],
        responses: {
          200: {
            description: "Tables and their columns",
            content: {
              "application/json": {
                schema: {
                  type: "object",
                  properties: {
                    database: { type: "string" },
                    schema: { type: "string" },
                    tables: {
                      type: "array",
                      items: {
                        type: "object",
                        properties: {
                          name: { type: "string" },
                          columns: {
                            type: "array",
                            items: { type: "object", properties: { name: { type: "string" }, type: { type: "string" } } },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
    },
    "/query": {
      post: {
        operationId: "runQuery",
        summary:
          "Run ONE read-only SELECT (or WITH ... SELECT) against Snowflake in Snowflake SQL dialect and return rows. Write/DDL statements are rejected.",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                required: ["sql"],
                properties: {
                  sql: { type: "string", description: "A single SELECT statement. Always use fully-qualified names: DATABASE.SCHEMA.TABLE." },
                  maxRows: { type: "integer", minimum: 1, maximum: MAX_ROWS_CAP, description: "Row cap, default 100." },
                },
              },
            },
          },
        },
        responses: {
          200: {
            description: "Query result",
            content: {
              "application/json": {
                schema: {
                  type: "object",
                  properties: {
                    columns: { type: "array", items: { type: "string" } },
                    rowCount: { type: "integer" },
                    truncatedAtMaxRows: { type: "boolean" },
                    rows: { type: "array", items: { type: "object", additionalProperties: true } },
                  },
                },
              },
            },
          },
          400: { description: "Rejected by the safety guard" },
        },
      },
    },
  },
};

// ---- HTTP ---------------------------------------------------------------------------------

const json = (res, status, body) => {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body, (_k, v) => (typeof v === "bigint" ? v.toString() : v)));
};

const readBody = (req) =>
  new Promise((resolve, reject) => {
    let data = "";
    req.on("data", (c) => (data += c));
    req.on("end", () => {
      try {
        resolve(data ? JSON.parse(data) : {});
      } catch (e) {
        reject(e);
      }
    });
  });

http
  .createServer(async (req, res) => {
    try {
      const { pathname, searchParams } = new URL(req.url, "http://localhost");
      const q = Object.fromEntries(searchParams);
      if (req.method === "GET" && pathname === "/openapi.json") return json(res, 200, openapi);
      if (req.method === "GET" && pathname === "/databases") return json(res, 200, await listDatabases());
      if (req.method === "GET" && pathname === "/schemas") return json(res, 200, await listSchemas(q));
      if (req.method === "GET" && pathname === "/tables") return json(res, 200, await listTables(q));
      if (req.method === "POST" && pathname === "/query") {
        const out = await runQuery(await readBody(req));
        return json(res, out.status, out.body);
      }
      json(res, 404, { error: "not found" });
    } catch (e) {
      console.error("tool error:", e.message);
      json(res, e.status ?? 500, { error: e.message });
    }
  })
  .listen(PORT, "127.0.0.1", () => console.log(`Snowflake tool server on http://127.0.0.1:${PORT} (openapi at /openapi.json)`));
