import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import http from 'node:http';
import { once } from 'node:events';
import { startChain } from '../src/chain.js';
import { encodeChunked } from '../src/framing.js';
import { sha256, http2Request } from '../src/runtime.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function startTestChain(t, options = {}) {
  const chain = await startChain({
    compression: options.compression ?? { mode: 'reencode', encoding: 'gzip', level: 1 },
    registryOptions: options.registryOptions ?? { memoryLimitBytes: 64 * 1024 * 1024, tenantConcurrency: 64 },
    ingressProtocol: options.ingressProtocol ?? 'http1',
    upstreamProtocol: options.upstreamProtocol ?? 'http1',
    retry: options.retry ?? { maxAttempts: 3, retryBaseDelayMs: 1 },
    maxBodyBytes: options.maxBodyBytes ?? 4 * 1024 * 1024,
  });
  t.after(async () => {
    await chain.close();
  });
  return chain;
}

function httpPost(port, path, headers, body) {
  return new Promise((resolve, reject) => {
    const request = http.request({
      host: '127.0.0.1',
      port,
      path,
      method: 'POST',
      headers,
    }, (response) => {
      const chunks = [];
      response.on('data', (chunk) => chunks.push(chunk));
      response.on('end', () => resolve({ status: response.statusCode, headers: response.headers, body: Buffer.concat(chunks) }));
    });
    request.on('error', reject);
    request.end(body);
  });
}

async function writeSharded(socket, payload, shardSize) {
  for (let offset = 0; offset < payload.length; offset += shardSize) {
    const chunk = payload.subarray(offset, Math.min(offset + shardSize, payload.length));
    if (!socket.write(chunk)) await once(socket, 'drain');
  }
}

function rawExchange(port, payload, options = {}) {
  return new Promise((resolve, reject) => {
    const socket = net.connect({ host: '127.0.0.1', port });
    let buffer = Buffer.alloc(0);
    let settled = false;
    const timer = setTimeout(() => fail(new Error(`raw exchange timeout, bytes=${buffer.length}`)), options.timeoutMs ?? 10000);

    function fail(error) {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      reject(error);
    }

    function succeed(value) {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      resolve(value);
    }

    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      const headerEnd = buffer.indexOf('\r\n\r\n');
      if (headerEnd === -1) return;
      const headerText = buffer.subarray(0, headerEnd).toString('latin1');
      const lengthMatch = /content-length:\s*(\d+)/i.exec(headerText);
      const contentLength = lengthMatch ? Number(lengthMatch[1]) : 0;
      if (buffer.length >= headerEnd + 4 + contentLength) {
        succeed(buffer.subarray(0, headerEnd + 4 + contentLength));
      }
    });
    socket.on('error', fail);
    socket.on('close', () => {
      if (!settled) fail(new Error(`socket closed before complete response: ${buffer.toString('latin1').slice(0, 200)}`));
    });
    socket.on('connect', async () => {
      try {
        await writeSharded(socket, payload, options.shardSize ?? 3);
        if (options.halfClose) socket.end();
      } catch (error) {
        fail(error);
      }
    });
  });
}

async function waitFor(predicate, timeoutMs = 3000, intervalMs = 20) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const value = predicate();
    if (value) return value;
    await sleep(intervalMs);
  }
  throw new Error('waitFor timed out');
}

test('H1 chain canonicalizes compression and verifies decoded body hash', async (t) => {
  const chain = await startTestChain(t);
  const body = Buffer.from(JSON.stringify({ tenant: 'tenant-a', requestId: 'e2e-1', data: 'boundary-safe' }));
  const response = await httpPost(chain.urls.ingressPort, '/upload', {
    'content-type': 'application/json',
    'x-tenant-id': 'tenant-a',
    'x-request-id': 'e2e-1',
    'content-length': body.length,
  }, body);

  assert.equal(response.status, 200);
  const json = JSON.parse(response.body.toString());
  assert.equal(json.requestId, 'e2e-1');
  assert.equal(json.tenantId, 'tenant-a');
  const record = chain.ledger.list({ requestId: 'e2e-1' })[0];
  assert.ok(record);
  assert.equal(record.tenantId, 'tenant-a');
  assert.equal(record.encoding, 'gzip');
  assert.equal(record.decodedSha256, sha256(body));
});

test('raw fragmented chunked request reaches upstream with exact payload', async (t) => {
  const chain = await startTestChain(t);
  const body = Buffer.from('raw-chunked-payload-'.repeat(30));
  const wire = Buffer.concat([
    Buffer.from('POST /raw-chunked HTTP/1.1\r\nHost: local\r\nX-Tenant-Id: tenant-b\r\nX-Request-Id: raw-chunk-1\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n'),
    encodeChunked(body, 5),
  ]);

  for (const shardSize of [1, 3, 17, 128]) {
    const response = await rawExchange(chain.urls.ingressPort, wire, { shardSize });
    assert.match(response.toString('latin1').split('\r\n')[0], / 200 /);
  }

  const records = chain.ledger.list({ requestId: 'raw-chunk-1' });
  assert.equal(records.length, 4);
  for (const record of records) {
    assert.equal(record.tenantId, 'tenant-b');
    assert.equal(record.decodedSha256, sha256(body));
  }
});

test('all reproducible ambiguity and truncation cases are rejected without upstream records', async (t) => {
  const chain = await startTestChain(t);
  const cases = [
    {
      name: 'cl-te-conflict',
      payload: Buffer.concat([
        Buffer.from('POST /smuggle HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-clte\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n'),
        encodeChunked(Buffer.from('hello world'), 5),
      ]),
    },
    {
      name: 'duplicate-cl-conflict',
      payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-dup-cl\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabc'),
    },
    {
      name: 'invalid-cl',
      payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-invalid-cl\r\nContent-Length: abc\r\n\r\n'),
    },
    {
      name: 'unsupported-te',
      payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-te\r\nTransfer-Encoding: gzip\r\n\r\n'),
    },
    {
      name: 'truncated-cl',
      payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-tr-cl\r\nContent-Length: 100\r\n\r\npartial'),
      halfClose: true,
    },
    {
      name: 'truncated-chunk',
      payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-tr-chunk\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n01234'),
      halfClose: true,
    },
    {
      name: 'bad-chunk-size',
      payload: Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nX-Request-Id: amb-bad-chunk\r\nTransfer-Encoding: chunked\r\n\r\nZZ\r\n'),
    },
  ];

  for (const testCase of cases) {
    for (const shardSize of [1, 3, 16]) {
      const response = await rawExchange(chain.urls.ingressPort, testCase.payload, {
        shardSize,
        halfClose: testCase.halfClose,
      });
      const statusLine = response.toString('latin1').split('\r\n')[0];
      assert.match(statusLine, /^HTTP\/1\.1 [45]\d\d /, `${testCase.name} shard=${shardSize}: ${statusLine}`);
      assert.doesNotMatch(statusLine, / 200 /);
    }
  }

  assert.equal(chain.ledger.records.some((record) => record.requestId.startsWith('amb-')), false);
});

test('concurrent mixed tenants and shard sizes have zero cross-request pollution', async (t) => {
  const chain = await startTestChain(t);
  const tenants = ['tenant-alpha', 'tenant-beta', 'tenant-gamma', 'tenant-delta', 'tenant-epsilon', 'tenant-zeta'];
  const expected = new Map();
  const requests = [];

  for (let index = 0; index < 72; index += 1) {
    const tenant = tenants[index % tenants.length];
    const requestId = `iso-${index}-${Math.random().toString(36).slice(2, 8)}`;
    const marker = `${tenant}:${requestId}:${index}`;
    const body = Buffer.from(JSON.stringify({
      tenant,
      requestId,
      marker,
      padding: 'k'.repeat(32 + (index % 256)),
    }));
    expected.set(requestId, { tenant, body });
    requests.push(httpPost(chain.urls.ingressPort, '/isolation', {
      'content-type': 'application/json',
      'x-tenant-id': tenant,
      'x-request-id': requestId,
      'content-length': body.length,
    }, body).then((response) => {
      assert.equal(response.status, 200, requestId);
    }));
  }

  await Promise.all(requests);
  assert.equal(chain.ledger.records.length, expected.size);
  for (const [requestId, { tenant, body }] of expected) {
    const record = chain.ledger.list({ requestId })[0];
    assert.ok(record, `missing record ${requestId}`);
    assert.equal(record.tenantId, tenant);
    assert.equal(record.decodedSha256, sha256(body));
  }
  assert.equal(chain.registry.snapshot().memory.usedBytes, 0);
});

test('mid-body client cancellation never commits a request upstream', async (t) => {
  const chain = await startTestChain(t);
  const headerEnd = Buffer.from(
    'POST /cancel-body HTTP/1.1\r\nHost: x\r\nX-Tenant-Id: tenant-cancel\r\nX-Request-Id: cancel-mid-body\r\nContent-Length: 8192\r\n\r\n',
    'latin1',
  ).length;
  const payload = Buffer.concat([
    Buffer.from('POST /cancel-body HTTP/1.1\r\nHost: x\r\nX-Tenant-Id: tenant-cancel\r\nX-Request-Id: cancel-mid-body\r\nContent-Length: 8192\r\n\r\n', 'latin1'),
    Buffer.alloc(8192, 0x61),
  ]);

  await new Promise((resolve, reject) => {
    const socket = net.connect(chain.urls.ingressPort, '127.0.0.1');
    socket.on('connect', () => {
      socket.write(payload.subarray(0, headerEnd + 40));
      setTimeout(() => {
        socket.destroy();
        resolve();
      }, 80);
    });
    socket.on('error', reject);
  });
  await sleep(250);

  assert.equal(chain.ledger.list({ requestId: 'cancel-mid-body' }).length, 0);
  const probe = await httpPost(chain.urls.ingressPort, '/alive', {
    'x-tenant-id': 'tenant-cancel',
    'x-request-id': 'cancel-probe',
    'content-length': 2,
  }, Buffer.from('ok'));
  assert.equal(probe.status, 200);
});

test('cancellation after full request propagates and releases concurrency and memory', async (t) => {
  const chain = await startTestChain(t);
  const payload = Buffer.from('cancel-hop-body');
  const wire = Buffer.concat([
    Buffer.from('POST /cancel-hop HTTP/1.1\r\nHost: x\r\nX-Tenant-Id: tenant-cancel-hop\r\nX-Request-Id: cancel-hop-1\r\nX-Test-Delay-Ms: 1000\r\nContent-Length: 15\r\n\r\n', 'latin1'),
    payload,
  ]);

  const socket = net.connect(chain.urls.ingressPort, '127.0.0.1');
  await once(socket, 'connect');
  await writeSharded(socket, wire, 11);
  await waitFor(() => chain.ledger.list({ requestId: 'cancel-hop-1' }).length > 0);
  socket.destroy();

  await waitFor(() => chain.registry.snapshot().global.active === 0, 3000);
  await waitFor(() => chain.registry.snapshot().memory.usedBytes === 0, 3000);
  assert.ok(chain.metrics.ingress.cancelled >= 1);
});

test('retry replays the same cached body after two 503 responses', async (t) => {
  const chain = await startTestChain(t);
  const body = Buffer.from('retry-body-'.repeat(40));
  const response = await httpPost(chain.urls.ingressPort, '/retry-503', {
    'content-type': 'text/plain',
    'x-tenant-id': 'tenant-retry',
    'x-request-id': 'retry-503-1',
    'idempotency-key': 'idem-503-1',
    'x-test-fault': 'status-503:2',
    'content-length': body.length,
  }, body);

  assert.equal(response.status, 200);
  const json = JSON.parse(response.body.toString());
  assert.equal(json.attempt, 3);
  const records = chain.ledger.list({ requestId: 'retry-503-1' });
  assert.equal(records.length, 3);
  assert.deepEqual(records.map((record) => record.attempt), [1, 2, 3]);
  for (const record of records) assert.equal(record.decodedSha256, sha256(body));
  assert.equal(chain.metrics.retry.retries, 2);
});

test('retry after upstream reset sends complete identical body on every attempt', async (t) => {
  const chain = await startTestChain(t);
  const body = Buffer.from('reset-retry-body-'.repeat(25));
  const response = await httpPost(chain.urls.ingressPort, '/retry-reset', {
    'content-type': 'text/plain',
    'x-tenant-id': 'tenant-retry',
    'x-request-id': 'retry-reset-1',
    'idempotency-key': 'idem-reset-1',
    'x-test-fault': 'reset-after-body:1',
    'content-length': body.length,
  }, body);

  assert.equal(response.status, 200);
  const records = chain.ledger.list({ requestId: 'retry-reset-1' });
  assert.equal(records.length, 2);
  for (const record of records) {
    assert.equal(record.wireBytes > 0, true);
    assert.equal(record.decodedSha256, sha256(body));
  }
  assert.equal(chain.metrics.retry.retries, 1);
});

test('non-idempotent POST without key is not automatically retried', async (t) => {
  const chain = await startTestChain(t);
  const body = Buffer.from('post-no-key');
  const response = await httpPost(chain.urls.ingressPort, '/no-retry', {
    'x-tenant-id': 'tenant-retry',
    'x-request-id': 'no-retry-1',
    'x-test-fault': 'status-503:1',
    'content-length': body.length,
  }, body);

  assert.equal(response.status, 503);
  assert.equal(chain.ledger.list({ requestId: 'no-retry-1' }).length, 1);
  assert.equal(chain.metrics.retry.retries, 0);
});

test('supports HTTP/2 client at ingress and HTTP/2 upstream', async (t) => {
  const h2Ingress = await startTestChain(t, { ingressProtocol: 'http2' });
  const h2Body = Buffer.from('h2-ingress-body-'.repeat(20));
  const h2Response = await http2Request({
    url: h2Ingress.urls.ingress,
    method: 'POST',
    headers: {
      'content-type': 'text/plain',
      'x-tenant-id': 'tenant-h2-in',
      'x-request-id': 'h2-ingress-1',
      'content-length': h2Body.length,
    },
    body: h2Body,
  });
  assert.equal(h2Response.status, 200);
  const h2Record = h2Ingress.ledger.list({ requestId: 'h2-ingress-1' })[0];
  assert.equal(h2Record.tenantId, 'tenant-h2-in');
  assert.equal(h2Record.decodedSha256, sha256(h2Body));

  const h2Upstream = await startTestChain(t, { upstreamProtocol: 'http2' });
  const h2UpBody = Buffer.from('h2-upstream-body-'.repeat(20));
  const h2UpResponse = await httpPost(h2Upstream.urls.ingressPort, '/h2-up', {
    'content-type': 'text/plain',
    'x-tenant-id': 'tenant-h2-up',
    'x-request-id': 'h2-upstream-1',
    'content-length': h2UpBody.length,
  }, h2UpBody);
  assert.equal(h2UpResponse.status, 200);
  const h2UpRecord = h2Upstream.ledger.list({ requestId: 'h2-upstream-1' })[0];
  assert.equal(h2UpRecord.decodedSha256, sha256(h2UpBody));
});

test('fixed memory budget rejects an oversized request instead of growing without bound', async (t) => {
  const chain = await startTestChain(t, { registryOptions: { memoryLimitBytes: 1 } });
  const body = Buffer.from('cannot-fit-budget');
  const response = await httpPost(chain.urls.ingressPort, '/budget', {
    'x-request-id': 'budget-1',
    'content-length': body.length,
  }, body);
  assert.equal(response.status, 503);
  const json = JSON.parse(response.body.toString());
  assert.equal(json.error.code, 'memory-limit-exceeded');
  assert.equal(chain.ledger.list({ requestId: 'budget-1' }).length, 0);
});
