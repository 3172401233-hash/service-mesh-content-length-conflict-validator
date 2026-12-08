#!/usr/bin/env node
import { startChain } from '../src/chain.js';
import { httpRequest } from '../src/runtime.js';
import { rawExchange } from '../src/raw-client.js';
import { encodeChunked } from '../src/framing.js';

const chain = await startChain({
  compression: { mode: 'reencode', encoding: 'gzip', level: 1 },
  registryOptions: { memoryLimitBytes: 64 * 1024 * 1024 },
  retry: { maxAttempts: 3, retryBaseDelayMs: 1 },
});

try {
  const payload = Buffer.from(JSON.stringify({ tenant: 'demo-tenant', message: 'boundary-safe' }));
  const normal = await httpRequest({
    url: chain.urls.ingress,
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-tenant-id': 'demo-tenant',
      'x-request-id': 'demo-normal',
      'content-length': String(payload.length),
    },
    body: payload,
  });

  const ambiguousWire = Buffer.concat([
    Buffer.from('POST /smuggle HTTP/1.1\r\nHost: local\r\nX-Request-Id: demo-ambiguous\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n'),
    encodeChunked(Buffer.from('hello world'), 5),
  ]);
  const ambiguousResponse = await rawExchange(chain.urls.ingressPort, ambiguousWire, { shardSize: 1 });

  const retryBody = Buffer.from('demo-retry-body');
  const retry = await httpRequest({
    url: chain.urls.ingress,
    method: 'POST',
    headers: {
      'content-type': 'text/plain',
      'x-tenant-id': 'demo-tenant',
      'x-request-id': 'demo-retry',
      'idempotency-key': 'demo-idempotency-key',
      'x-test-fault': 'status-503:1',
      'content-length': String(retryBody.length),
    },
    body: retryBody,
  });

  const report = {
    topology: chain.urls,
    normal: { status: normal.status, response: JSON.parse(normal.body.toString()) },
    ambiguous: {
      statusLine: ambiguousResponse.toString('latin1').split('\r\n')[0],
      upstreamRecords: chain.ledger.list({ requestId: 'demo-ambiguous' }).length,
    },
    retry: { status: retry.status, response: JSON.parse(retry.body.toString()) },
    records: chain.ledger.list().map((record) => ({
      tenantId: record.tenantId,
      requestId: record.requestId,
      attempt: record.attempt,
      encoding: record.encoding,
      decodedSha256: record.decodedSha256,
    })),
    registry: chain.registry.snapshot(),
  };
  console.log(JSON.stringify(report, null, 2));
} finally {
  await chain.close();
}
