import { test } from "node:test";
import assert from "node:assert/strict";
import { checkSql, clampRows } from "./guard.mjs";

const ok = (s) => assert.equal(checkSql(s).ok, true, s);
const bad = (s) => assert.equal(checkSql(s).ok, false, s);

test("allows reads", () => {
  ok("select * from t");
  ok("SELECT a, b FROM t WHERE x = 'drop table'; ");
  ok("with c as (select 1) select * from c");
  ok("select 'a;b' as s from t");
  ok("select updated_at, created_by from t");
  ok("select replace(name, 'a', 'b') as n, comment from t");
});
test("blocks writes and tricks", () => {
  bad("delete from t");
  bad("select 1; drop table t");
  bad("select * from t; select 2");
  bad("insert into t values (1)");
  bad("create table x as select 1");
  bad("call my_proc()");
  bad("select 1 /* x */; update t set a=1");
  bad("with c as (select 1) delete from t");
  bad("");
  bad(undefined);
});
test("clamps rows", () => {
  assert.equal(clampRows(undefined), 100);
  assert.equal(clampRows(99999), 1000);
  assert.equal(clampRows(0), 1);
});

import { readFileSync, readdirSync } from "node:fs";
test("allows every golden query from the knowledge docs", () => {
  const dir = new URL("../../snowflake/zap/knowledge/", import.meta.url);
  let n = 0;
  for (const f of readdirSync(dir).filter((f) => /^(fuel_consumption|idle_stay|recent_noon)/.test(f))) {
    const sql = readFileSync(new URL(f, dir), "utf8").match(/sql: \|\n([\s\S]*?)\n\n  filters_used/)[1]
      .replace(/<tenant>/g, "ACME").replace(/<imo>/g, "9721748").replace(/<lookback_days>/g, "30");
    assert.equal(checkSql(sql).ok, true, f);
    n++;
  }
  assert.equal(n, 3);
});
