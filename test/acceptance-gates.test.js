import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { runAcceptance } from '../src/acceptance.js';

test('fast acceptance passes correctness, isolation, cancellation, retry and SLA gates', async () => {
  const reportPath = path.join(os.tmpdir(), `boundary-acceptance-${process.pid}.json`);
  const report = await runAcceptance({ fast: true, reportPath });
  assert.equal(report.ok, true, JSON.stringify(report.gates, null, 2));
  for (const [gate, passed] of Object.entries(report.gates)) {
    assert.equal(passed, true, gate);
  }
  assert.equal(report.checks.ambiguity.missed.length, 0);
  assert.equal(report.checks.pollution.mismatchCount, 0);
  assert.equal(report.checks.cancellation.leaks, 0);
  assert.equal(report.checks.retry.failureCount, 0);
});
