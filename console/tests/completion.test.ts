import assert from "node:assert/strict";
import test from "node:test";
import { completionTables } from "../src/lib/sql.ts";

test("aliases belong to the statement at the cursor", () => {
  const sql = 'select a.x from previous a; select a.y from "ns"."orders" AS a join users u on a.id=u.id';
  assert.deepEqual([...completionTables(sql, 9, "a")], ["previous"]);
  assert.deepEqual([...completionTables(sql, sql.indexOf("a.y"), "A")], ["ns.orders"]);
  assert.deepEqual([...completionTables(sql, sql.length)], ["ns.orders", "users"]);
});

test("quoted strings and comments do not add table references", () => {
  const sql = "select 'from nope;' from t join u on t.x=u.x /* join fake */ -- from hidden";
  assert.deepEqual([...completionTables(sql, 8)], ["t", "u"]);
  assert.deepEqual([...completionTables(sql, 8, "missing")], []);
});
