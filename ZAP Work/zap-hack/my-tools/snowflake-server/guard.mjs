// SQL safety guard for the Snowflake tool. This is a second line of defence:
// the real protection is connecting with a READ-ONLY Snowflake role.

const FORBIDDEN = [
  "insert", "update", "delete", "merge", "drop", "create", "alter", "truncate",
  "grant", "revoke", "copy", "call", "execute", "use", "undrop",
];

export const MAX_ROWS_CAP = 1000;

/** Returns { ok: true, sql } with a single trailing ';' removed, or { ok: false, reason }. */
export function checkSql(raw) {
  if (typeof raw !== "string" || !raw.trim()) {
    return { ok: false, reason: "sql must be a non-empty string" };
  }
  let sql = raw.trim().replace(/;+\s*$/, "");
  // Strip comments and string literals before inspecting keywords.
  const stripped = sql
    .replace(/--[^\n]*/g, " ")
    .replace(/\/\*[\s\S]*?\*\//g, " ")
    .replace(/'(?:[^']|'')*'/g, "''")
    .replace(/"(?:[^"]|"")*"/g, '""');
  if (stripped.includes(";")) {
    return { ok: false, reason: "only a single statement is allowed" };
  }
  if (!/^\s*\(*\s*(select|with)\b/i.test(stripped)) {
    return { ok: false, reason: "only SELECT / WITH queries are allowed" };
  }
  const words = new Set(stripped.toLowerCase().match(/[a-z_]+/g) ?? []);
  const hit = FORBIDDEN.find((w) => words.has(w));
  if (hit) {
    return { ok: false, reason: `keyword not allowed: ${hit.toUpperCase()}` };
  }
  return { ok: true, sql };
}

export function clampRows(n, fallback = 100) {
  const v = Number.isFinite(n) ? Math.floor(n) : fallback;
  return Math.min(Math.max(v, 1), MAX_ROWS_CAP);
}
