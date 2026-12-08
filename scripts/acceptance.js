#!/usr/bin/env node
import { runAcceptance } from '../src/acceptance.js';

const args = process.argv.slice(2);
const fast = args.includes('--fast');
const strict = args.includes('--strict');
const report = await runAcceptance({ fast });

const performance = report.checks.performance;
const summary = {
  ok: report.ok,
  profile: report.profile,
  reportPath: report.reportPath,
  gates: report.gates,
  statistics: report.statistics,
  correctness: {
    h1: report.checks.correctnessH1 ? {
      requests: report.checks.correctnessH1.requests,
      failures: report.checks.correctnessH1.failures.length,
    } : null,
    h2: report.checks.correctnessH2 ? {
      requests: report.checks.correctnessH2.requests,
      failures: report.checks.correctnessH2.failures.length,
    } : null,
  },
  ambiguity: report.checks.ambiguity && {
    attempts: report.checks.ambiguity.attempts,
    detected: report.checks.ambiguity.detected,
    missed: report.checks.ambiguity.missed.length,
    upstreamLeaks: report.checks.ambiguity.upstreamLeaks,
  },
  pollution: report.checks.pollution && {
    requests: report.checks.pollution.requests,
    mismatches: report.checks.pollution.mismatchCount,
  },
  cancellation: report.checks.cancellation,
  retry: report.checks.retry && {
    cases: report.checks.retry.cases,
    failures: report.checks.retry.failureCount,
  },
  mixed: report.checks.mixed,
  performance: performance && {
    throughputRatioMedian: performance.throughput.ratioMedian,
    guardedRpsMedian: performance.throughput.guardedRpsMedian,
    baselineRpsMedian: performance.throughput.baselineRpsMedian,
    addedP99MedianMs: performance.latency.addedP99MedianMs,
    guardedP99MedianMs: performance.latency.guardedP99MedianMs,
    baselineP99MedianMs: performance.latency.baselineP99MedianMs,
    memoryPeakBytes: performance.memory.peakBytes,
    memoryLimitBytes: performance.memory.fixedLimitBytes,
  },
  errors: report.errors,
};

console.log(JSON.stringify(summary, null, 2));
if (!report.ok) {
  console.error('\nAcceptance gates failed.');
  for (const [gate, passed] of Object.entries(report.gates)) {
    if (!passed) console.error(`- FAIL ${gate}`);
  }
  if (strict) process.exitCode = 1;
} else {
  console.log('\nAcceptance gates passed.');
}
