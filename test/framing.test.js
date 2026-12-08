import test from 'node:test';
import assert from 'node:assert/strict';
import {
  Http1RequestFramer,
  parseRequests,
  encodeChunked,
  FramingError,
} from '../src/framing.js';

function encodeRequest({
  method = 'POST',
  target = '/upload',
  headers = [],
  body = Buffer.alloc(0),
  framing = 'content-length',
  chunkSize = 7,
} = {}) {
  const headerLines = [`${method} ${target} HTTP/1.1`, 'Host: boundary.test'];
  let wireBody = body;
  let hasLength = false;
  let hasChunked = false;
  for (const [name, value] of headers) {
    headerLines.push(`${name}: ${value}`);
    if (name.toLowerCase() === 'content-length') hasLength = true;
    if (name.toLowerCase() === 'transfer-encoding') hasChunked = true;
  }
  if (framing === 'content-length') {
    if (!hasLength) headerLines.push(`Content-Length: ${body.length}`);
  } else if (framing === 'chunked') {
    if (!hasChunked) headerLines.push('Transfer-Encoding: chunked');
    wireBody = encodeChunked(body, chunkSize);
  }
  return Buffer.concat([Buffer.from(headerLines.join('\r\n') + '\r\n\r\n', 'latin1'), wireBody]);
}

function feedInShards(bytes, shardSize) {
  const framer = new Http1RequestFramer();
  const requests = [];
  for (let offset = 0; offset < bytes.length; offset += shardSize) {
    const result = framer.feed(bytes.subarray(offset, Math.min(offset + shardSize, bytes.length)));
    requests.push(...result.requests);
    if (result.error) throw result.error;
  }
  framer.finish();
  return requests;
}

test('parses content-length bodies independently of TCP shard boundaries', () => {
  const body = Buffer.from('tenant-a:' + 'x'.repeat(5000));
  const wire = encodeRequest({ body, headers: [['X-Tenant-Id', 'tenant-a']] });
  for (const shardSize of [1, 2, 3, 7, 16, 64, 257, 4096, wire.length]) {
    const [request] = feedInShards(wire, shardSize);
    assert.equal(request.body.equals(body), true, `shard=${shardSize}`);
    assert.equal(request.framing, 'fixed');
    assert.equal(request.headers.find(([name]) => name === 'x-tenant-id')[1], 'tenant-a');
  }
});

test('parses chunked bodies and preserves decoded payload', () => {
  const body = Buffer.from('chunked payload '.repeat(100));
  const wire = encodeRequest({ body, framing: 'chunked', chunkSize: 13 });
  for (const shardSize of [1, 5, 13, 32, 128]) {
    const [request] = feedInShards(wire, shardSize);
    assert.equal(request.framing, 'chunked');
    assert.equal(request.body.equals(body), true, `shard=${shardSize}`);
  }
});

test('parses pipelined requests and keeps the next message boundary', () => {
  const first = encodeRequest({ target: '/one', body: Buffer.from('one') });
  const second = encodeRequest({ target: '/two', body: Buffer.from('two-two') });
  const stream = Buffer.concat([first, second]);
  const requests = feedInShards(stream, 4);
  assert.equal(requests.length, 2);
  assert.equal(requests[0].target, '/one');
  assert.equal(requests[0].body.toString(), 'one');
  assert.equal(requests[1].target, '/two');
  assert.equal(requests[1].body.toString(), 'two-two');
});

test('detects Content-Length and Transfer-Encoding ambiguity with offsets', () => {
  const body = Buffer.from('hello world');
  const chunkedWire = encodeChunked(body, 5);
  const wire = Buffer.concat([
    Buffer.from('POST /smuggle HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n'),
    chunkedWire,
  ]);
  const framer = new Http1RequestFramer();
  const result = framer.feed(wire);
  assert.equal(result.requests.length, 0);
  assert.ok(result.error instanceof FramingError);
  assert.equal(result.error.code, 'content-length-transfer-encoding-conflict');
  assert.equal(result.error.status, 400);
  assert.equal(result.error.details.contentLength, 5);
  assert.ok(result.error.details.chunkWireEnd > 0);
});

test('rejects conflicting and invalid Content-Length values', () => {
  const cases = [
    'Content-Length: 5\r\nContent-Length: 6',
    'Content-Length: abc',
    'Content-Length: -1',
    'Content-Length: 1_0',
  ];
  for (const headerLine of cases) {
    const wire = Buffer.from(`POST / HTTP/1.1\r\nHost: x\r\n${headerLine}\r\n\r\n`);
    assert.throws(() => parseRequests(wire), (error) => error instanceof FramingError, headerLine);
  }
});

test('accepts repeated identical Content-Length as a warning ambiguity', () => {
  const wire = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nContent-Length: 3\r\n\r\nabc');
  const [request] = parseRequests(wire);
  assert.equal(request.body.toString(), 'abc');
  assert.deepEqual(request.ambiguities, ['duplicate-content-length']);
});

test('rejects unsupported transfer codings and malformed chunk syntax', () => {
  const unsupported = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip, chunked\r\n\r\n');
  assert.throws(
    () => parseRequests(unsupported),
    (error) => error.code === 'unsupported-transfer-coding',
  );

  const badSize = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nZZ\r\n');
  assert.throws(() => parseRequests(badSize), (error) => error.code === 'malformed-chunk-size');

  const badCrlf = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWikiX\r\n');
  assert.throws(
    () => parseRequests(badCrlf),
    (error) => ['malformed-chunk-data-framing', 'truncated-request'].includes(error.code),
  );
});

test('reports truncated fixed and chunked bodies instead of committing them', () => {
  const fixed = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\npartial');
  assert.throws(() => parseRequests(fixed), (error) => error.code === 'truncated-request');

  const chunked = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n01234');
  assert.throws(() => parseRequests(chunked), (error) => error.code === 'truncated-request');

  const truncatedChunkLine = Buffer.from('POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1');
  assert.throws(() => parseRequests(truncatedChunkLine), (error) => error.code === 'truncated-request');
});

test('does not let bytes after a fixed body become part of the request', () => {
  const wire = Buffer.from(
    'POST /first HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabcGET /second HTTP/1.1\r\nHost: x\r\n\r\n',
  );
  const requests = parseRequests(wire);
  assert.equal(requests.length, 2);
  assert.equal(requests[0].body.toString(), 'abc');
  assert.equal(requests[1].target, '/second');
});

test('is invariant under deterministic pseudo-random sharding for valid streams', () => {
  const body = Buffer.from(Array.from({ length: 4096 }, (_, index) => 97 + (index % 26)));
  const wire = encodeRequest({ body, framing: 'chunked', chunkSize: 17 });
  let seed = 123456789;
  const randomShard = () => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return 1 + (seed % 80);
  };
  const framer = new Http1RequestFramer();
  const received = [];
  for (let offset = 0; offset < wire.length;) {
    const size = randomShard();
    const result = framer.feed(wire.subarray(offset, Math.min(offset + size, wire.length)));
    received.push(...result.requests);
    assert.equal(result.error, null);
    offset += size;
  }
  framer.finish();
  assert.equal(received.length, 1);
  assert.ok(received[0].body.equals(body));
});
