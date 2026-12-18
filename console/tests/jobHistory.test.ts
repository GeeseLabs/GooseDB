import assert from "node:assert/strict";
import test from "node:test";
import { jobHistory } from "../src/lib/jobHistory.ts";

const jobs = [
  { job_id: "job_A01", sql: "select id from orders", state: "Succeeded" },
  { job_id: "job_B02", sql: "select name from products", state: "Failed" },
];

test("keep selection only while visible in history", () => {
  assert.equal(jobHistory(jobs, "ALL", "SELECT", "job_B02").activeJob, jobs[1]);
  assert.equal(jobHistory(jobs, "FAILED", "", "job_A01").activeJob, jobs[1]);
  assert.equal(jobHistory(jobs, "ALL", "  job_a01 ", "job_B02").activeJob, jobs[0]);
});

test("no matching job leaves no inspector or actions", () => {
  assert.deepEqual(jobHistory(jobs, "FAILED", "orders", "job_B02"), { filtered: [], activeJob: null });
});
