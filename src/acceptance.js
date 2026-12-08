import fs from 'node:fs/promises';
import path from 'node:path';
import http2 from 'node:http2';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import { startChain } from './chain.js';
import { startBaselineChain } from './baseline-chain.js';
import { runLoad, median as medianValue } from './load.js';
import { rawExchange, rawPipeline, cancelPartialRequest, sleep } from './raw-client.js';
import { encodeChunked } from './framing.js';
import { sha256, encodeEncoding, httpRequest, http2Request } from './runtime.js';

const currentDirectory = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(currentDirectory, '..');

function median(values) {
  return medianValue(values, 0.5);
}

function startChildServer(scriptPath, env = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [scriptPath], {
      cwd: projectRoot,
      env: { ...process.env, ...env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      child.kill('SIGKILL');
      reject(new Error(`Timed out starting ${path.basename(scriptPath)}: ${stderr.slice(-500)}`));
    }, 20000);

    child.stdout.on('data', (chunk) => {
      stdout += chunk.toString();
      const line = stdout.split('\n').find((candidate) => candidate.trim().startsWith('{'));
      if (!line) return;
      try {
        const message = JSON.parse(line);
        if (!message.ready || settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({
          child,
          urls: message.urls,
          stop: async () => {
            child.kill('SIGTERM');
            await Promise.race([
              once(child, 'exit').catch(() => {}),
              sleep(2000),
            ]);
            if (!child.killed) child.kill('SIGKILL');
          },
        });
      } catch {
        // Wait for the complete ready line.
      }
    });
    child.stderr.on('data', (chunk) => { stderr += chunk.toString(); });
    child.on('exit', (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(new Error(`${path.basename(scriptPath)} exited with code ${code}: ${stderr.slice(-800)}`));
    });
  });
}

function buildRawRequest({ target = '/', headers = [], body = Buffer.alloc(0), framing = 'content-length', chunkSize = 7 }) {
  const lines = [`POST ${target} HTTP/1.1`, 'Host: acceptance.local'];
  const hasLength = headers.some(([name]) => name.toLowerCase() === 'content-length');
  const hasChunked = headers.some(([name]) => name.toLowerCase() === 'transfer-encoding');
  for (const [name, value] of headers) lines.push(`${name}: ${value}`);
  let wireBody = body;
  if (framing === 'content-length' && !hasLength) lines.push(`Content-Length: ${body.length}`);
  if (framing === 'chunked' && !hasChunked) {
    lines.push('Transfer-Encoding: chunked');
    wireBody = encodeChunked(body, chunkSize);
  }
  return Buffer.concat([Buffer.from(lines.join('\r\n') + '\r\n\r\n', 'latin1'), wireBody]);
}

async function closeChains(chains) {
  await Promise.all(chains.map((chain) => chain.close().catch(() => {})));
  chains.length = 0;
}

async function runCorrectnessH1(chain, profile, seed, stats) {
  const requests = profile.correctness;
  const failures = [];
  const shardSizes = [1, 3, 7, 64];
  const sizes = [0, 1, 15, 16, 17, 64, 256, 1024, 4096];

  for (let index = 0; index < requests; index += 1) {
    const tenant = `tenant-${index % 8}`;
    const requestId = `correct-h1-${seed}-${index}`;
    const size = sizes[index % sizes.length];
    const payload = size === 0
      ? Buffer.alloc(0)
      : Buffer.from(JSON.stringify({ tenant, requestId, index, seed, padding: 'a'.repeat(size) }));
    const encoding = ['none', 'gzip', 'deflate'][index % 3];
    const wireBody = encoding === 'none' ? payload : await encodeEncoding(payload, encoding, { level: 1 });
    const transport = ['http', 'raw-cl', 'raw-chunk'][index % 3];
    const headers = [
      ['x-tenant-id', tenant],
      ['x-request-id', requestId],
      ['content-type', 'application/octet-stream'],
    ];
    if (encoding !== 'none') headers.push(['content-encoding', encoding]);

    let status = 0;
    try {
      if (transport === 'http') {
        const response = await httpRequest({
          url: chain.urls.ingress,
          method: 'POST',
          headers: Object.fromEntries([...headers, ['content-length', String(wireBody.length)]]),
          body: wireBody,
        });
        status = response.status;
      } else if (transport === 'raw-cl') {
        const wire = buildRawRequest({ headers, body: wireBody, framing: 'content-length' });
        const response = await rawExchange(chain.urls.ingressPort, wire, { shardSize: shardSizes[index % shardSizes.length] });
        status = Number(response.toString('latin1').split('\r\n')[0].split(' ')[1]);
      } else {
        const wire = buildRawRequest({ headers, body: wireBody, framing: 'chunked', chunkSize: 5 + (index % 13) });
        const response = await rawExchange(chain.urls.ingressPort, wire, { shardSize: shardSizes[(index + 1) % shardSizes.length] });
        status = Number(response.toString('latin1').split('\r\n')[0].split(' ')[1]);
      }
    } catch (error) {
      failures.push({ requestId, stage: 'transport', message: error.message });
      stats.normalRejections += 1;
      continue;
    }
    stats.normalRequests += 1;
    if (status !== 200) stats.normalRejections += 1;

    const record = chain.ledger.list({ requestId })[0];
    if (status !== 200 || !record || record.tenantId !== tenant || record.decodedSha256 !== sha256(payload)) {
      failures.push({
        requestId,
        status,
        hasRecord: Boolean(record),
        tenant: record?.tenantId,
        expectedSha: sha256(payload),
        actualSha: record?.decodedSha256,
      });
    }
  }

  return { requests, failures, mismatches: failures.length };
}

async function runCorrectnessH2(chain, profile, seed, stats) {
  const requests = Math.max(8, Math.floor(profile.correctness / 4));
  const failures = [];
  for (let index = 0; index < requests; index += 1) {
    const tenant = `h2-tenant-${index % 4}`;
    const requestId = `correct-h2-${seed}-${index}`;
    const payload = Buffer.from(JSON.stringify({ tenant, requestId, index, padding: 'b'.repeat(128 + index * 37) }));
    const encoding = index % 2 === 0 ? 'none' : 'gzip';
    const body = encoding === 'none' ? payload : await encodeEncoding(payload, 'gzip', { level: 1 });
    const response = await http2Request({
      url: chain.urls.ingress,
      method: 'POST',
      headers: {
        'content-type': 'application/octet-stream',
        'x-tenant-id': tenant,
        'x-request-id': requestId,
        'content-length': String(body.length),
        ...(encoding === 'gzip' ? { 'content-encoding': 'gzip' } : {}),
      },
      body,
    });
    stats.normalRequests += 1;
    if (response.status !== 200) stats.normalRejections += 1;
    const record = chain.ledger.list({ requestId })[0];
    if (response.status !== 200 || !record || record.tenantId !== tenant || record.decodedSha256 !== sha256(payload)) {
      failures.push({ requestId, status: response.status, actual: record?.decodedSha256, expected: sha256(payload) });
    }
  }
  return { requests, failures, mismatches: failures.length };
}

async function runAmbiguity(chain, profile) {
  const cases = [
    { name: 'cl-te-conflict', payload: Buffer.concat([
      Buffer.from('POST /smuggle HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-clte\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n'),
      encodeChunked(Buffer.from('hello world'), 5),
    ]) },
    { name: 'duplicate-cl-conflict', payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-dup-cl\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabc') },
    { name: 'invalid-cl', payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-invalid-cl\r\nContent-Length: abc\r\n\r\n') },
    { name: 'unsupported-te', payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-te\r\nTransfer-Encoding: gzip\r\n\r\n') },
    { name: 'truncated-cl', payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-tr-cl\r\nContent-Length: 100\r\n\r\npartial'), halfClose: true },
    { name: 'truncated-chunk', payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-tr-chunk\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n01234'), halfClose: true },
    { name: 'bad-chunk-size', payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: accept-amb-bad-chunk\r\nTransfer-Encoding: chunked\r\n\r\nZZ\r\n') },
  ];
  const missed = [];
  let attempts = 0;
  let detected = 0;

  for (const testCase of cases) {
    for (const shardSize of profile.ambiguityShards) {
      attempts += 1;
      try {
        const response = await rawExchange(chain.urls.ingressPort, testCase.payload, {
          shardSize,
          halfClose: testCase.halfClose,
        });
        const status = Number(response.toString('latin1').split('\r\n')[0].split(' ')[1]);
        if (status >= 400) detected += 1;
        else missed.push({ name: testCase.name, shardSize, status });
      } catch (error) {
        missed.push({ name: testCase.name, shardSize, error: error.message });
      }
    }
  }

  const upstreamLeaks = chain.ledger.records.filter((record) => record.requestId.startsWith('accept-amb-')).length;
  return { cases: cases.length, attempts, detected, missed, upstreamLeaks };
}

async function runPipelineIsolation(chain, profile, seed) {
  const count = profile.pipeline;
  const wires = [];
  const expected = [];
  for (let index = 0; index < count; index += 1) {
    const tenant = `pipe-tenant-${index % 4}`;
    const requestId = `pipeline-${seed}-${index}`;
    const body = Buffer.from(`PIPE|${tenant}|${requestId}|${'z'.repeat(32 + index)}`);
    expected.push({ tenant, requestId, body });
    wires.push(buildRawRequest({
      target: `/pipe/${index}`,
      headers: [
        ['x-tenant-id', tenant],
        ['x-request-id', requestId],
        ['content-type', 'text/plain'],
      ],
      body,
    }));
  }
  const responses = await rawPipeline(chain.urls.ingressPort, wires, { shardSize: profile.pipelineShard });
  const failures = [];
  responses.forEach((response, index) => {
    const item = expected[index];
    let json = null;
    try { json = JSON.parse(response.body.toString()); } catch {}
    const record = chain.ledger.list({ requestId: item.requestId })[0];
    if (response.status !== 200 || json?.requestId !== item.requestId || !record || record.decodedSha256 !== sha256(item.body)) {
      failures.push({ index, status: response.status, requestId: item.requestId, responseRequestId: json?.requestId });
    }
  });
  return { requests: count, responses: responses.length, failures, mismatches: failures.length };
}

async function runPollution(chain, profile, seed, stats) {
  const count = profile.pollution;
  const tenants = Array.from({ length: 8 }, (_, index) => `poll-tenant-${index}`);
  const expected = new Map();
  const tasks = [];
  for (let index = 0; index < count; index += 1) {
    const tenant = tenants[index % tenants.length];
    const requestId = `poll-${seed}-${index}`;
    const body = Buffer.from(JSON.stringify({ tenant, requestId, index, marker: `MARKER-${tenant}-${requestId}`, padding: 'q'.repeat(64 + (index % 512)) }));
    expected.set(requestId, { tenant, body });
    tasks.push(httpRequest({
      url: chain.urls.ingress,
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-tenant-id': tenant,
        'x-request-id': requestId,
        'content-length': String(body.length),
      },
      body,
    }).then((response) => {
      stats.normalRequests += 1;
      if (response.status !== 200) stats.normalRejections += 1;
      if (response.status !== 200) throw new Error(`pollution request ${requestId} status ${response.status}`);
    }));
  }
  await Promise.all(tasks);
  const mismatches = [];
  for (const [requestId, item] of expected) {
    const record = chain.ledger.list({ requestId })[0];
    if (!record || record.tenantId !== item.tenant || record.decodedSha256 !== sha256(item.body)) {
      mismatches.push({ requestId, tenant: item.tenant, actualTenant: record?.tenantId, hasRecord: Boolean(record) });
    }
  }
  return { requests: count, mismatches, mismatchCount: mismatches.length };
}

async function runCancellation(chain, h2Chain, profile, seed) {
  const count = profile.cancelCount;
  const wireTemplate = (index) => Buffer.concat([
    Buffer.from(`POST /cancel-body HTTP/1.1\r\nHost: x\r\nX-Tenant-Id: cancel-tenant\r\nX-Request-Id: cancel-storm-${seed}-${index}\r\nContent-Length: 8192\r\n\r\n`, 'latin1'),
    Buffer.alloc(8192, 0x61),
  ]);
  const headerLength = Buffer.from(`POST /cancel-body HTTP/1.1\r\nHost: x\r\nX-Tenant-Id: cancel-tenant\r\nX-Request-Id: cancel-storm-${seed}-0\r\nContent-Length: 8192\r\n\r\n`, 'latin1').length;
  const tasks = [];
  for (let index = 0; index < count; index += 1) {
    const prefix = headerLength + 20 + (index * 37) % 480;
    tasks.push(cancelPartialRequest(chain.urls.ingressPort, wireTemplate(index), prefix, { destroyDelayMs: 5 + (index % 20) }));
  }
  await Promise.all(tasks);
  await sleep(350);
  const leaks = chain.ledger.records.filter((record) => record.requestId.startsWith(`cancel-storm-${seed}-`)).length;

  let h2Leaks = 0;
  if (h2Chain && profile.h2CancelCount > 0) {
    const client = http2.connect(h2Chain.urls.ingress);
    client.on('error', () => {});
    const streams = [];
    for (let index = 0; index < profile.h2CancelCount; index += 1) {
      const request = client.request({
        ':method': 'POST',
        ':path': '/cancel-h2',
        'x-tenant-id': 'h2-cancel',
        'x-request-id': `h2-cancel-${seed}-${index}`,
        'content-length': '8192',
      });
      request.on('error', () => {});
      request.write(Buffer.alloc(128 + index % 256, 0x62));
      streams.push(new Promise((resolve) => setTimeout(() => {
        request.destroy();
        resolve();
      }, 10 + (index % 40))));
    }
    await Promise.all(streams);
    await sleep(300);
    client.close();
    h2Leaks = h2Chain.ledger.records.filter((record) => record.requestId.startsWith(`h2-cancel-${seed}-`)).length;
  }

  const registrySnapshot = chain.registry.snapshot();
  return {
    canceled: count + profile.h2CancelCount,
    leaks,
    h2Leaks,
    activeGlobal: registrySnapshot.global.active,
    memoryUsedBytes: registrySnapshot.memory.usedBytes,
  };
}

async function runRetryMatrix(chain, profile, seed, countOverride) {
  const count = countOverride ?? profile.retryCount;
  const faultSequences = [
    { name: 'status-503', count: 2 },
    { name: 'status-500', count: 2 },
    { name: 'reset-after-body', count: 1 },
    { name: 'status-503', count: 1 },
  ];
  const failures = [];
  for (let index = 0; index < count; index += 1) {
    const fault = faultSequences[index % faultSequences.length];
    const requestId = `retry-${seed}-${index}`;
    const idempotencyKey = `idem-${seed}-${index}`;
    const body = Buffer.alloc(1 + (index * 137) % 4096, 97 + (index % 26));
    try {
      const response = await httpRequest({
        url: chain.urls.ingress,
        method: 'POST',
        headers: {
          'content-type': 'application/octet-stream',
          'x-tenant-id': 'retry-tenant',
          'x-request-id': requestId,
          'idempotency-key': idempotencyKey,
          'x-test-fault': `${fault.name}:${fault.count}`,
          'content-length': String(body.length),
        },
        body,
      });
      if (response.status !== 200) throw new Error(`final status ${response.status}: ${response.body.toString().slice(0, 160)}`);
      const records = chain.ledger.list({ requestId });
      const expectedAttempts = fault.count + 1;
      if (records.length !== expectedAttempts) throw new Error(`records ${records.length}, expected ${expectedAttempts}`);
      for (const record of records) {
        if (record.decodedSha256 !== sha256(body)) throw new Error('retry body hash mismatch');
      }
    } catch (error) {
      failures.push({ requestId, message: error.message });
    }
  }

  const nonIdempotentId = `retry-no-key-${seed}`;
  const nonIdempotentBody = Buffer.from('non-idempotent-body');
  const nonIdempotent = await httpRequest({
    url: chain.urls.ingress,
    method: 'POST',
    headers: {
      'x-tenant-id': 'retry-tenant',
      'x-request-id': nonIdempotentId,
      'x-test-fault': 'status-503:1',
      'content-length': String(nonIdempotentBody.length),
    },
    body: nonIdempotentBody,
  });
  const nonIdempotentRecords = chain.ledger.list({ requestId: nonIdempotentId }).length;
  if (nonIdempotent.status !== 503 || nonIdempotentRecords !== 1) {
    failures.push({ requestId: nonIdempotentId, status: nonIdempotent.status, records: nonIdempotentRecords });
  }

  return { cases: count + 1, failures, failureCount: failures.length, retryMetric: chain.metrics.retry.retries };
}

async function runMixedChaos(chain, h2Chain, profile, seed, stats) {
  const load = await runLoad(chain.urls.ingressPort, {
    total: profile.mixedLoadTotal,
    concurrency: profile.mixedConcurrency,
    minSize: 256,
    maxSize: 2048,
    seed: seed + 900,
    label: 'mixed-normal',
    tenant: 'mixed-normal',
  });
  stats.normalRequests += load.completed;
  stats.normalRejections += load.errors;
  const [retry, cancellation] = await Promise.all([
    runRetryMatrix(chain, profile, seed + 1000, profile.mixedRetryCount),
    runCancellation(chain, h2Chain, { ...profile, cancelCount: profile.mixedCancelCount, h2CancelCount: 0 }, seed + 2000),
  ]);
  return {
    loadErrors: load.errors,
    loadRps: load.rps,
    retryFailures: retry.failureCount,
    cancellationLeaks: cancellation.leaks,
    activeGlobal: cancellation.activeGlobal,
    memoryUsedBytes: cancellation.memoryUsedBytes,
  };
}

async function runPerformance(profile) {
  const memoryLimitBytes = 128 * 1024 * 1024;
  const guardedServer = await startChildServer(path.join(currentDirectory, 'chain-server.js'), {
    COMPRESSION_MODE: 'reencode',
    COMPRESSION_ENCODING: 'gzip',
    COMPRESSION_LEVEL: '1',
    MEMORY_LIMIT_BYTES: String(memoryLimitBytes),
    GLOBAL_CONCURRENCY: '512',
    TENANT_CONCURRENCY: '256',
  });
  const baselineServer = await startChildServer(path.join(currentDirectory, 'baseline-server.js'));
  const guardedPort = guardedServer.urls.ingressPort;
  const baselinePort = baselineServer.urls.ingressPort;
  try {
    await runLoad(guardedPort, { total: 80, concurrency: 16, minSize: 256, maxSize: 1024, label: 'warm-guarded' });
    await runLoad(baselinePort, { total: 80, concurrency: 16, minSize: 256, maxSize: 1024, label: 'warm-baseline' });

    const throughputRounds = [];
    for (let round = 0; round < profile.perfRounds; round += 1) {
      const guardedLoad = await runLoad(guardedPort, {
        total: profile.perfTotal,
        concurrency: profile.perfConcurrency,
        minSize: 512,
        maxSize: 4096,
        seed: 500 + round,
        label: `throughput-guarded-${round}`,
      });
      const baselineLoad = await runLoad(baselinePort, {
        total: profile.perfTotal,
        concurrency: profile.perfConcurrency,
        minSize: 512,
        maxSize: 4096,
        seed: 700 + round,
        label: `throughput-baseline-${round}`,
      });
      throughputRounds.push({
        round,
        guardedRps: guardedLoad.rps,
        baselineRps: baselineLoad.rps,
        ratio: guardedLoad.rps / baselineLoad.rps,
        guardedP99Ms: guardedLoad.p99Ms,
        baselineP99Ms: baselineLoad.p99Ms,
        guardedErrors: guardedLoad.errors,
        baselineErrors: baselineLoad.errors,
      });
    }

    await runLoad(guardedPort, { total: 120, concurrency: 1, minSize: 256, maxSize: 256, label: 'latency-warm-g' });
    await runLoad(baselinePort, { total: 120, concurrency: 1, minSize: 256, maxSize: 256, label: 'latency-warm-b' });
    const latencyDeltas = [];
    const guardedP99 = [];
    const baselineP99 = [];
    for (let round = 0; round < profile.seqRounds; round += 1) {
      const runGuarded = (seedOffset) => runLoad(guardedPort, {
        total: profile.seqTotal,
        concurrency: 1,
        minSize: 256,
        maxSize: 256,
        seed: 900 + seedOffset,
        label: `latency-guarded-${round}`,
      });
      const runBaseline = (seedOffset) => runLoad(baselinePort, {
        total: profile.seqTotal,
        concurrency: 1,
        minSize: 256,
        maxSize: 256,
        seed: 1100 + seedOffset,
        label: `latency-baseline-${round}`,
      });
      let guardedLoad;
      let baselineLoad;
      if (round % 2 === 0) {
        guardedLoad = await runGuarded(round);
        baselineLoad = await runBaseline(round);
      } else {
        baselineLoad = await runBaseline(round + 100);
        guardedLoad = await runGuarded(round + 100);
      }
      latencyDeltas.push(guardedLoad.p99Ms - baselineLoad.p99Ms);
      guardedP99.push(guardedLoad.p99Ms);
      baselineP99.push(baselineLoad.p99Ms);
    }

    const metricsResponse = await httpRequest({
      url: `http://127.0.0.1:${guardedServer.urls.upstreamPort}/__admin/metrics`,
      method: 'GET',
    });
    const registrySnapshot = JSON.parse(metricsResponse.body.toString());
    const memory = registrySnapshot.memory;
    return {
      throughput: {
        rounds: throughputRounds,
        guardedRpsMedian: median(throughputRounds.map((round) => round.guardedRps)),
        baselineRpsMedian: median(throughputRounds.map((round) => round.baselineRps)),
        ratioMedian: median(throughputRounds.map((round) => round.ratio)),
        errors: throughputRounds.some((round) => round.guardedErrors > 0),
      },
      latency: {
        rounds: latencyDeltas.map((delta, index) => ({ deltaP99Ms: delta, guardedP99Ms: guardedP99[index], baselineP99Ms: baselineP99[index] })),
        guardedP99MedianMs: median(guardedP99),
        baselineP99MedianMs: median(baselineP99),
        addedP99MedianMs: median(latencyDeltas),
        thresholdMs: 2,
      },
      memory: { ...memory, fixedLimitBytes: memoryLimitBytes },
    };
  } finally {
    await guardedServer.stop();
    await baselineServer.stop();
  }
}

export async function runAcceptance(options = {}) {
  const fast = Boolean(options.fast);
  const seed = options.seed ?? 20261209;
  const profile = fast ? {
    correctness: 24,
    ambiguityShards: [1, 3, 16],
    pipeline: 12,
    pipelineShard: 64,
    pollution: 48,
    cancelCount: 60,
    h2CancelCount: 12,
    retryCount: 12,
    mixedLoadTotal: 120,
    mixedConcurrency: 32,
    mixedRetryCount: 6,
    mixedCancelCount: 24,
    perfRounds: 2,
    perfTotal: 300,
    perfConcurrency: 16,
    seqRounds: 9,
    seqTotal: 250,
  } : {
    correctness: 96,
    ambiguityShards: [1, 2, 3, 7, 16, 64],
    pipeline: 32,
    pipelineShard: 37,
    pollution: 240,
    cancelCount: 240,
    h2CancelCount: 40,
    retryCount: 36,
    mixedLoadTotal: 600,
    mixedConcurrency: 64,
    mixedRetryCount: 18,
    mixedCancelCount: 80,
    perfRounds: 4,
    perfTotal: 1000,
    perfConcurrency: 32,
    seqRounds: 11,
    seqTotal: 400,
  };

  const report = {
    schema: 'service-mesh-boundary-guard-acceptance/1',
    startedAt: new Date().toISOString(),
    profile: fast ? 'fast' : 'full',
    seed,
    environment: { node: process.version, platform: process.platform, arch: process.arch },
    checks: {},
    gates: {},
    statistics: { normalRequests: 0, normalRejections: 0 },
    errors: [],
    ok: false,
  };
  const unhandledRejections = [];
  const onUnhandledRejection = (error) => unhandledRejections.push(error?.stack ?? String(error));
  process.on('unhandledRejection', onUnhandledRejection);
  const chains = [];

  try {
    const chain = await startChain({
      compression: { mode: 'reencode', encoding: 'gzip', level: 1 },
      registryOptions: { memoryLimitBytes: 128 * 1024 * 1024, globalConcurrency: 512, tenantConcurrency: 128 },
      retry: { maxAttempts: 5, retryBaseDelayMs: 1 },
    });
    chains.push(chain);
    const h2Chain = await startChain({
      ingressProtocol: 'http2',
      compression: { mode: 'reencode', encoding: 'gzip', level: 1 },
      registryOptions: { memoryLimitBytes: 128 * 1024 * 1024, globalConcurrency: 512, tenantConcurrency: 128 },
      retry: { maxAttempts: 5, retryBaseDelayMs: 1 },
    });
    chains.push(h2Chain);

    report.checks.correctnessH1 = await runCorrectnessH1(chain, profile, seed, report.statistics);
    report.checks.correctnessH2 = await runCorrectnessH2(h2Chain, profile, seed, report.statistics);
    report.checks.ambiguity = await runAmbiguity(chain, profile);
    report.checks.pipeline = await runPipelineIsolation(chain, profile, seed);
    report.checks.pollution = await runPollution(chain, profile, seed, report.statistics);
    report.checks.cancellation = await runCancellation(chain, h2Chain, profile, seed);
    report.checks.retry = await runRetryMatrix(chain, profile, seed);
    report.checks.mixed = await runMixedChaos(chain, h2Chain, profile, seed, report.statistics);

    await closeChains(chains);
    report.checks.performance = await runPerformance(profile);

    const ambiguity = report.checks.ambiguity;
    const correctness = report.checks.correctnessH1;
    const correctnessH2 = report.checks.correctnessH2;
    const pollution = report.checks.pollution;
    const pipeline = report.checks.pipeline;
    const cancellation = report.checks.cancellation;
    const retry = report.checks.retry;
    const mixed = report.checks.mixed;
    const performance = report.checks.performance;
    const rejectionRate = report.statistics.normalRequests === 0
      ? 1
      : report.statistics.normalRejections / report.statistics.normalRequests;

    report.gates = {
      ambiguityMissedZero: ambiguity.missed.length === 0 && ambiguity.upstreamLeaks === 0,
      crossRequestPollutionZero: correctness.mismatches === 0
        && correctnessH2.mismatches === 0
        && pollution.mismatchCount === 0
        && pipeline.mismatches === 0,
      normalFalseRejectBelow0_5Percent: rejectionRate < 0.005,
      p99AddedLatencyAtMost2Ms: performance.latency.addedP99MedianMs <= 2,
      throughputAtLeastBaseline90Percent: performance.throughput.ratioMedian >= 0.9,
      memoryBufferFixedCap: performance.memory.peakBytes <= performance.memory.fixedLimitBytes
        && performance.memory.usedBytes === 0,
      cancellationAndRetryClean: cancellation.leaks === 0
        && cancellation.h2Leaks === 0
        && cancellation.activeGlobal === 0
        && cancellation.memoryUsedBytes === 0
        && retry.failureCount === 0
        && mixed.loadErrors === 0
        && mixed.retryFailures === 0
        && mixed.cancellationLeaks === 0
        && mixed.activeGlobal === 0
        && mixed.memoryUsedBytes === 0
        && unhandledRejections.length === 0,
    };
    report.statistics.falseRejectionRate = rejectionRate;
    report.statistics.unhandledRejections = unhandledRejections.length;
    report.ok = Object.values(report.gates).every(Boolean);
    report.finishedAt = new Date().toISOString();

    const reportPath = options.reportPath ?? path.join(projectRoot, 'reports', 'acceptance-report.json');
    await fs.mkdir(path.dirname(reportPath), { recursive: true });
    await fs.writeFile(reportPath, `${JSON.stringify(report, null, 2)}\n`);
    report.reportPath = reportPath;
  } catch (error) {
    report.errors.push({ message: error.message, stack: error.stack });
    report.ok = false;
  } finally {
    process.removeListener('unhandledRejection', onUnhandledRejection);
    await closeChains(chains);
  }

  return report;
}
