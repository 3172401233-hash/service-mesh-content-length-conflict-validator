import http from 'node:http';
import http2 from 'node:http2';
import net from 'node:net';
import { performance } from 'node:perf_hooks';
import {
  TenantRegistry,
  readBody,
  decodeEncoding,
  applyCompressionPolicy,
  httpRequest,
  http2Request,
  isRetryableTransportError,
  isRetryableStatus,
  errorResponse,
  createId,
  sha256,
  parseFaultHeader,
  CompressionError,
} from './runtime.js';
import { Http1RequestFramer, encodeHttp1Message, FramingError } from './framing.js';

const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'proxy-connection',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
]);

function delay(ms, signal) {
  if (!ms) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(resolve, ms);
    timer.unref?.();
    signal?.addEventListener('abort', () => {
      clearTimeout(timer);
      const error = new Error('Delay aborted');
      error.name = 'AbortError';
      reject(error);
    }, { once: true });
  });
}

function listen(server, host = '127.0.0.1', port = 0) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => {
      server.removeListener('error', reject);
      resolve(server);
    });
  });
}

function closeServer(server) {
  return new Promise((resolve) => {
    if (!server || server.listening === false) return resolve();
    server.close(() => resolve());
    server.closeAllConnections?.();
    for (const socket of server._boundarySockets ?? []) socket.destroy();
  });
}

function trackConnections(server) {
  server._boundarySockets = new Set();
  server.on('connection', (socket) => {
    server._boundarySockets.add(socket);
    socket.setNoDelay?.(true);
    socket.setKeepAlive?.(true, 1000);
    socket.on('close', () => server._boundarySockets.delete(socket));
  });
  return server;
}

function headerEntries(headers) {
  if (Array.isArray(headers)) {
    return headers
      .filter(([name]) => !String(name).startsWith(':'))
      .map(([name, value]) => [name.toLowerCase(), Array.isArray(value) ? value.join(', ') : String(value)]);
  }
  return Object.entries(headers)
    .filter(([name]) => !name.startsWith(':'))
    .map(([name, value]) => [name.toLowerCase(), Array.isArray(value) ? value.join(', ') : String(value)]);
}

function getHeader(headers, name) {
  const lower = name.toLowerCase();
  if (Array.isArray(headers)) {
    const found = headers.find(([key]) => String(key).toLowerCase() === lower);
    return found?.[1];
  }
  const value = headers[name] ?? headers[lower];
  return Array.isArray(value) ? value.join(', ') : value;
}

function forwardHeaders(headers, overrides = {}) {
  const result = {};
  for (const [name, value] of headerEntries(headers)) {
    if (HOP_BY_HOP.has(name) || name === 'host' || name === 'content-length') continue;
    result[name] = value;
  }
  Object.assign(result, overrides);
  return result;
}

function responseHeadersForClient(headers, body) {
  const result = [];
  for (const [name, value] of headerEntries(headers)) {
    if (HOP_BY_HOP.has(name) || name === 'content-length') continue;
    result.push([name, value]);
  }
  result.push(['content-length', String(body.length)]);
  return result;
}

export class UpstreamLedger {
  constructor() {
    this.records = [];
    this.faultCounts = new Map();
    this.idempotentResponses = new Map();
  }

  reset() {
    this.records.length = 0;
    this.faultCounts.clear();
    this.idempotentResponses.clear();
  }

  record(entry) {
    this.records.push({ ...entry, recordedAt: new Date().toISOString() });
  }

  list(filter = {}) {
    return this.records.filter((record) => {
      if (filter.tenant && record.tenantId !== filter.tenant) return false;
      if (filter.requestId && record.requestId !== filter.requestId) return false;
      return true;
    });
  }

  attemptCount(requestId) {
    return this.records.filter((record) => record.requestId === requestId).length;
  }
}

export function createUpstreamServer(options = {}) {
  const ledger = options.ledger ?? new UpstreamLedger();
  const registry = options.registry ?? new TenantRegistry();
  const limits = { maxBodyBytes: options.maxBodyBytes ?? 32 * 1024 * 1024 };
  const server = trackConnections(options.protocol === 'http2' ? http2.createServer() : http.createServer());

  async function handleRequest({ method, target, headers, bodyStream, responseStream, isH2 }) {
    const tenantId = headers['x-tenant-id'] || 'default';
    const requestId = headers['x-request-id'] || createId('up');
    const attempt = Number.parseInt(headers['x-boundary-attempt'] || '1', 10) || 1;
    const fault = parseFaultHeader(headers['x-test-fault']);
    const delayMs = Number.parseInt(headers['x-test-delay-ms'] || '0', 10) || 0;
    const idempotencyKey = headers['idempotency-key'] || headers['x-idempotency-key'] || null;

    if (target === '/__admin/records' && method === 'GET') {
      return sendJson(isH2, responseStream, 200, { records: ledger.list() });
    }
    if (target === '/__admin/reset' && method === 'POST') {
      ledger.reset();
      return sendJson(isH2, responseStream, 200, { reset: true });
    }
    if (target === '/__admin/metrics' && method === 'GET') {
      return sendJson(isH2, responseStream, 200, registry.snapshot());
    }

    const abortController = new AbortController();
    if (isH2) {
      bodyStream.on('close', () => {
        if (!bodyStream.writableFinished) abortController.abort();
      });
    } else {
      bodyStream.on('aborted', () => abortController.abort());
    }

    const received = await readBody(bodyStream, {
      maxBytes: limits.maxBodyBytes,
      budget: registry.budget,
      signal: abortController.signal,
    });

    let decoded = received.body;
    let decodeError = null;
    const encoding = headers['content-encoding'] || null;
    if (encoding) {
      try {
        decoded = await decodeEncoding(received.body, encoding);
      } catch (error) {
        decodeError = error;
      }
    }

    const record = {
      tenantId,
      requestId,
      attempt,
      method,
      target,
      encoding,
      wireBytes: received.bytes,
      decodedBytes: decoded.length,
      wireSha256: sha256(received.body),
      decodedSha256: sha256(decoded),
      headers: {
        'x-tenant-id': tenantId,
        'x-request-id': requestId,
        'x-boundary-attempt': String(attempt),
        'idempotency-key': idempotencyKey,
      },
      fault: fault ? `${fault.name}:${fault.count}` : null,
      decodeError: decodeError?.code ?? null,
    };
    ledger.record(record);
    received.release();

    if (decodeError) {
      return sendJson(isH2, responseStream, decodeError.status ?? 400, {
        error: { code: decodeError.code, message: decodeError.message, requestId, attempt },
      });
    }

    if (fault?.name === 'reset-after-body' && attempt <= fault.count) {
      if (isH2) responseStream.destroy(new Error('Injected upstream reset'));
      else responseStream.socket.destroy();
      return;
    }

    if (delayMs > 0) await delay(delayMs, abortController.signal);

    if (fault?.name?.startsWith('status-') && attempt <= fault.count) {
      const status = Number.parseInt(fault.name.split('-')[1], 10) || 500;
      return sendJson(isH2, responseStream, status, { fault: true, requestId, attempt, status });
    }

    if (idempotencyKey && ledger.idempotentResponses.has(idempotencyKey) && attempt === 1) {
      const cached = ledger.idempotentResponses.get(idempotencyKey);
      return sendJson(isH2, responseStream, cached.status, cached.body);
    }

    const responseBody = headers['x-test-echo']
      ? decoded
      : Buffer.from(JSON.stringify({
          ok: true,
          tenantId,
          requestId,
          attempt,
          wireBytes: record.wireBytes,
          decodedBytes: record.decodedBytes,
          decodedSha256: record.decodedSha256,
        }));

    if (idempotencyKey) {
      ledger.idempotentResponses.set(idempotencyKey, { status: 200, body: responseBody });
    }

    return sendResponse(isH2, responseStream, 200, {
      'content-type': headers['x-test-echo'] ? 'application/octet-stream' : 'application/json; charset=utf-8',
      'x-request-id': requestId,
      'x-boundary-attempt': String(attempt),
      'x-decoded-sha256': record.decodedSha256,
    }, responseBody);
  }

  function sendJson(isH2, responseStream, status, payload) {
    return sendResponse(isH2, responseStream, status, { 'content-type': 'application/json; charset=utf-8' }, Buffer.from(JSON.stringify(payload)));
  }

  function sendResponse(isH2, responseStream, status, headers, body) {
    if (isH2) {
      if (responseStream.destroyed) return;
      responseStream.respond({ ':status': status, ...headers, 'content-length': String(body.length) });
      responseStream.end(body);
      return;
    }
    if (responseStream.writableEnded || responseStream.destroyed) return;
    responseStream.writeHead(status, { ...headers, 'content-length': String(body.length) });
    responseStream.end(body);
  }

  if (options.protocol === 'http2') {
    server.on('stream', (stream, headers) => {
      handleRequest({ method: headers[':method'], target: headers[':path'], headers, bodyStream: stream, responseStream: stream, isH2: true })
        .catch((error) => {
          if (!stream.destroyed) sendJson(true, stream, error.status ?? 500, { error: { code: error.code ?? 'upstream-error', message: error.message } });
          else stream.destroy();
        });
    });
  } else {
    server.on('request', (req, res) => {
      handleRequest({ method: req.method, target: req.url, headers: req.headers, bodyStream: req, responseStream: res, isH2: false })
        .catch((error) => {
          if (!res.headersSent) sendJson(false, res, error.status ?? 500, { error: { code: error.code ?? 'upstream-error', message: error.message } });
          else res.destroy();
        });
    });
  }

  server.ledger = ledger;
  return server;
}

export function createRetryGateway(options = {}) {
  const registry = options.registry ?? new TenantRegistry();
  const ledger = options.ledger ?? new UpstreamLedger();
  const metrics = { requests: 0, attempts: 0, retries: 0, transportErrors: 0, cancelled: 0 };
  const server = trackConnections(http.createServer(async (req, res) => {
    const controller = new AbortController();
    let finished = false;
    res.on('close', () => {
      if (!finished && !res.writableFinished) controller.abort();
    });
    req.on('aborted', () => controller.abort());

    try {
      await registry.withTenant(req.headers['x-tenant-id'] || 'default', controller.signal, async (tenant) => {
        metrics.requests += 1;
        const received = await readBody(req, {
          maxBytes: options.maxBodyBytes ?? 32 * 1024 * 1024,
          budget: registry.budget,
        });

        try {
          const requestId = req.headers['x-request-id'] || createId('req');
          const idempotencyKey = req.headers['idempotency-key'] || req.headers['x-idempotency-key'] || null;
          const idempotentMethod = ['GET', 'HEAD', 'PUT', 'DELETE', 'OPTIONS'].includes(req.method);
          const retryAllowed = idempotentMethod || Boolean(idempotencyKey) || options.retryNonIdempotent === true;
          const maxAttempts = retryAllowed ? options.maxAttempts ?? 3 : 1;
          const headers = forwardHeaders(req.headers, {
            'x-request-id': requestId,
            'x-boundary-gateway': 'retry-ledger',
          });

          let finalResponse = null;
          let lastError = null;

          for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
            if (controller.signal.aborted) {
              const abortError = new Error('Request cancelled before retry attempt');
              abortError.name = 'AbortError';
              throw abortError;
            }
            metrics.attempts += 1;
            headers['x-boundary-attempt'] = String(attempt);
            const started = performance.now();

            try {
              const requestSender = options.upstreamProtocol === 'http2' ? http2Request : httpRequest;
              const response = await requestSender({
                url: options.upstreamUrl,
                method: req.method,
                headers,
                body: received.body,
                signal: controller.signal,
                timeoutMs: options.requestTimeoutMs ?? 15000,
              });
              metrics.lastAttemptMs = performance.now() - started;

              if (isRetryableStatus(response.status) && attempt < maxAttempts) {
                metrics.retries += 1;
                await delay((options.retryBaseDelayMs ?? 1) * 2 ** (attempt - 1), controller.signal);
                continue;
              }
              finalResponse = response;
              break;
            } catch (error) {
              lastError = error;
              metrics.transportErrors += 1;
              if (error?.name === 'AbortError' || controller.signal.aborted) {
                metrics.cancelled += 1;
                throw error;
              }
              if (attempt < maxAttempts && retryAllowed && isRetryableTransportError(error)) {
                metrics.retries += 1;
                await delay((options.retryBaseDelayMs ?? 1) * 2 ** (attempt - 1), controller.signal);
                continue;
              }
              throw error;
            }
          }

          if (!finalResponse) throw lastError ?? new Error('Retry gateway produced no response');
          tenant.success += 1;
          finished = true;
          res.writeHead(finalResponse.status, responseHeadersForClient(finalResponse.headers, finalResponse.body));
          res.end(finalResponse.body);
        } finally {
          received.release();
        }
      });
    } catch (error) {
      if (error?.name === 'AbortError' || controller.signal.aborted) {
        if (!res.destroyed) res.destroy();
        return;
      }
      const payload = errorResponse(error.status ?? 502, error.code ?? 'retry-gateway-error', error.message);
      if (!res.headersSent) {
        res.writeHead(payload.status, payload.headers);
        res.end(payload.body);
      } else {
        res.destroy();
      }
    }
  }));
  server.metrics = metrics;
  server.ledger = ledger;
  return server;
}

export function createCompressionSidecar(options = {}) {
  const registry = options.registry ?? new TenantRegistry();
  const metrics = { requests: 0, compressedBytesIn: 0, compressedBytesOut: 0, reencoded: 0, lastStageMs: 0 };
  const policy = options.compression ?? { mode: 'reencode', encoding: 'gzip', level: 1 };
  const server = trackConnections(http.createServer(async (req, res) => {
    const controller = new AbortController();
    let finished = false;
    res.on('close', () => {
      if (!finished && !res.writableFinished) controller.abort();
    });
    req.on('aborted', () => controller.abort());

    try {
      await registry.withTenant(req.headers['x-tenant-id'] || 'default', controller.signal, async (tenant) => {
        metrics.requests += 1;
        const received = await readBody(req, {
          maxBytes: options.maxBodyBytes ?? 32 * 1024 * 1024,
          budget: registry.budget,
        });

        try {
          const started = performance.now();
          const entries = headerEntries(req.headers);
          const transformed = await applyCompressionPolicy(received.body, entries, policy);
          metrics.lastStageMs = performance.now() - started;
          metrics.compressedBytesIn += received.bytes;
          metrics.compressedBytesOut += transformed.body.length;
          if (transformed.reencoded) metrics.reencoded += 1;

          const headers = forwardHeaders(req.headers, {
            'x-compression-stage': transformed.reencoded ? 'reencoded' : 'passthrough',
            'x-compression-policy': policy.mode,
            'content-length': String(transformed.body.length),
          });
          if (transformed.encoding) headers['content-encoding'] = transformed.encoding;
          else delete headers['content-encoding'];

          const response = await httpRequest({
            url: options.nextUrl,
            method: req.method,
            headers,
            body: transformed.body,
            signal: controller.signal,
            timeoutMs: options.requestTimeoutMs ?? 15000,
          });

          tenant.success += 1;
          finished = true;
          res.writeHead(response.status, responseHeadersForClient(response.headers, response.body));
          res.end(response.body);
        } finally {
          received.release();
        }
      });
    } catch (error) {
      if (error?.name === 'AbortError' || controller.signal.aborted) {
        if (!res.destroyed) res.destroy();
        return;
      }
      const payload = errorResponse(error.status ?? 502, error.code ?? 'compression-sidecar-error', error.message);
      if (!res.headersSent) {
        res.writeHead(payload.status, payload.headers);
        res.end(payload.body);
      } else {
        res.destroy();
      }
    }
  }));
  server.metrics = metrics;
  return server;
}

function sendRawError(socket, seq, error, state) {
  const payload = errorResponse(error.status ?? 400, error.code ?? 'framing-error', error.message, {
    offset: error.offset ?? null,
    stage: error.stage ?? null,
  });
  state.outbox.set(seq, {
    status: payload.status,
    headers: [
      ...Object.entries(payload.headers),
      ['Connection', 'close'],
    ],
    body: payload.body,
    closeConnection: true,
  });
  drainRawOutbox(socket, state);
}

function drainRawOutbox(socket, state) {
  while (state.outbox.has(state.nextSeq)) {
    const response = state.outbox.get(state.nextSeq);
    state.outbox.delete(state.nextSeq);
    state.nextSeq += 1;
    if (socket.destroyed) return;
    socket.write(encodeHttp1Message(response));
    if (response.closeConnection) {
      socket.end();
      return;
    }
  }
}

export function createRawIngress(options = {}) {
  const registry = options.registry ?? new TenantRegistry();
  const metrics = { connections: 0, requests: 0, rejected: 0, cancelled: 0 };
  const server = trackConnections(net.createServer((socket) => {
    metrics.connections += 1;
    const framer = new Http1RequestFramer({
      maxHeaderBytes: options.maxHeaderBytes ?? 16 * 1024,
      maxBodyBytes: options.maxBodyBytes ?? 16 * 1024 * 1024,
    });
    const state = {
      nextSeq: 0,
      outbox: new Map(),
      controllers: new Set(),
      closed: false,
    };

    socket.on('data', (chunk) => {
      let result;
      try {
        result = framer.feed(chunk);
      } catch (error) {
        metrics.rejected += 1;
        sendRawError(socket, state.nextSeq, error, state);
        return;
      }

      for (const request of result.requests) {
        metrics.requests += 1;
        const seq = request.ordinal;
        void handleRawRequest(socket, state, request, seq);
      }

      if (result.error) {
        metrics.rejected += 1;
        sendRawError(socket, result.error.ordinal ?? state.nextSeq, result.error, state);
      }
    });

    socket.on('end', () => {
      try {
        framer.finish();
      } catch (error) {
        if (!socket.destroyed) sendRawError(socket, state.nextSeq, error, state);
      }
    });

    const abortAll = () => {
      state.closed = true;
      for (const controller of state.controllers) controller.abort();
      state.controllers.clear();
    };
    socket.on('close', abortAll);
    socket.on('error', () => abortAll());
  }));

  async function handleRawRequest(socket, state, request, seq) {
    const controller = new AbortController();
    state.controllers.add(controller);
    let budgetRelease = null;

    try {
      budgetRelease = registry.budget.reserve(request.body.length);
    } catch (error) {
      metrics.rejected += 1;
      state.outbox.set(seq, {
        status: 503,
        headers: [['Content-Type', 'application/json'], ['Connection', 'keep-alive']],
        body: Buffer.from(JSON.stringify({ error: { code: error.code, message: error.message } })),
      });
      drainRawOutbox(socket, state);
      state.controllers.delete(controller);
      return;
    }

    try {
      const tenantId = getHeader(request.headers, 'x-tenant-id') || 'default';
      const requestId = getHeader(request.headers, 'x-request-id') || createId('req');
      const connectionHeader = getHeader(request.headers, 'connection');
      await registry.withTenant(tenantId, controller.signal, async () => {
        const headers = forwardHeaders(request.headers, {
        'content-length': String(request.body.length),
          'x-request-id': requestId,
          'x-boundary-ingress': 'strict-framing-kernel',
        });
        const connectionClose = connectionHeader?.toLowerCase().includes('close') || request.version === 'HTTP/1.0';
        const response = await httpRequest({
          url: options.nextUrl,
          method: request.method,
          headers,
          body: request.body,
          signal: controller.signal,
          timeoutMs: options.requestTimeoutMs ?? 15000,
        });

        const responseHeaders = responseHeadersForClient(response.headers, response.body);
        if (connectionClose) responseHeaders.push(['Connection', 'close']);
        else responseHeaders.push(['Connection', 'keep-alive']);

        state.outbox.set(seq, {
          status: response.status,
          headers: responseHeaders,
          body: response.body,
          closeConnection: connectionClose,
        });
        drainRawOutbox(socket, state);
      });
    } catch (error) {
      if (controller.signal.aborted || socket.destroyed) {
        metrics.cancelled += 1;
        return;
      }
      metrics.rejected += 1;
      const payload = errorResponse(error.status ?? 502, error.code ?? 'ingress-forward-error', error.message);
      state.outbox.set(seq, {
        status: payload.status,
        headers: [...Object.entries(payload.headers), ['Connection', 'keep-alive']],
        body: payload.body,
      });
      drainRawOutbox(socket, state);
    } finally {
      budgetRelease?.();
      state.controllers.delete(controller);
    }
  }

  server.metrics = metrics;
  return server;
}

export function createHttp2Ingress(options = {}) {
  const registry = options.registry ?? new TenantRegistry();
  const metrics = { streams: 0, requests: 0, rejected: 0, cancelled: 0 };
  const server = trackConnections(http2.createServer());

  server.on('stream', (stream, headers) => {
    metrics.streams += 1;
    const controller = new AbortController();
    stream.on('close', () => {
      if (!stream.writableFinished) controller.abort();
    });

    let received = null;
    void (async () => {
      const tenantId = headers['x-tenant-id'] || 'default';
      try {
        const transferEncoding = headers['transfer-encoding'];
        if (transferEncoding && transferEncoding !== 'trailers') {
          throw new FramingError('http2-transfer-encoding-forbidden', 'HTTP/2 does not allow chunked Transfer-Encoding', { status: 400 });
        }

        received = await readBody(stream, {
          maxBytes: options.maxBodyBytes ?? 16 * 1024 * 1024,
          budget: registry.budget,
        });
        metrics.requests += 1;

        if (headers['content-length'] !== undefined) {
          const declared = Number(headers['content-length']);
          if (!Number.isSafeInteger(declared) || declared !== received.bytes) {
            throw new FramingError('http2-content-length-mismatch', `HTTP/2 body length ${received.bytes} does not match Content-Length ${headers['content-length']}`, { status: 400 });
          }
        }

        await registry.withTenant(tenantId, controller.signal, async () => {
          const outgoing = {};
          for (const [name, value] of headerEntries(headers)) {
            if (HOP_BY_HOP.has(name) || name === 'content-length') continue;
            outgoing[name] = value;
          }
          outgoing['content-length'] = String(received.bytes);
          outgoing['x-request-id'] = headers['x-request-id'] || createId('req');
          outgoing['x-boundary-ingress'] = 'http2-stream-guard';

          const response = await httpRequest({
            url: options.nextUrl,
            method: headers[':method'] || 'POST',
            headers: outgoing,
            body: received.body,
            signal: controller.signal,
            timeoutMs: options.requestTimeoutMs ?? 15000,
          });
          received?.release();

          if (stream.destroyed) return;
          const h2Headers = { ':status': response.status, 'content-length': String(response.body.length) };
          for (const [name, value] of responseHeadersForClient(response.headers, response.body)) {
            if (!HOP_BY_HOP.has(name) && name !== 'content-length') h2Headers[name] = value;
          }
          stream.respond(h2Headers);
          stream.end(response.body);
        });
      } catch (error) {
        received?.release();
        if (controller.signal.aborted || stream.destroyed) {
          metrics.cancelled += 1;
          return;
        }
        metrics.rejected += 1;
        const status = error.status ?? 502;
        const payload = Buffer.from(JSON.stringify({ error: { code: error.code ?? 'h2-ingress-error', message: error.message } }));
        if (!stream.headersSent) {
          stream.respond({ ':status': status, 'content-type': 'application/json', 'content-length': String(payload.length) });
          stream.end(payload);
        } else {
          stream.destroy();
        }
      }
    })();
  });

  server.metrics = metrics;
  return server;
}

export async function startChain(options = {}) {
  const ledger = options.ledger ?? new UpstreamLedger();
  const registry = options.registry ?? new TenantRegistry(options.registryOptions ?? {});
  const limits = {
    maxBodyBytes: options.maxBodyBytes ?? 16 * 1024 * 1024,
    maxHeaderBytes: options.maxHeaderBytes ?? 16 * 1024,
  };

  const upstream = createUpstreamServer({
    protocol: options.upstreamProtocol ?? 'http1',
    ledger,
    registry,
    maxBodyBytes: limits.maxBodyBytes,
  });
  await listen(upstream);

  const retry = createRetryGateway({
    upstreamUrl: `http://127.0.0.1:${upstream.address().port}`,
    upstreamProtocol: options.upstreamProtocol ?? 'http1',
    registry,
    ledger,
    maxBodyBytes: limits.maxBodyBytes,
    retry: options.retry,
  });
  await listen(retry);

  const compressor = createCompressionSidecar({
    nextUrl: `http://127.0.0.1:${retry.address().port}`,
    registry,
    compression: options.compression ?? { mode: 'reencode', encoding: 'gzip', level: 1 },
    maxBodyBytes: limits.maxBodyBytes,
  });
  await listen(compressor);

  const ingress = options.ingressProtocol === 'http2'
    ? createHttp2Ingress({ nextUrl: `http://127.0.0.1:${compressor.address().port}`, registry, maxBodyBytes: limits.maxBodyBytes })
    : createRawIngress({ nextUrl: `http://127.0.0.1:${compressor.address().port}`, registry, ...limits });
  await listen(ingress);

  const urls = {
    ingress: `http://127.0.0.1:${ingress.address().port}`,
    ingressPort: ingress.address().port,
    compressor: `http://127.0.0.1:${compressor.address().port}`,
    compressorPort: compressor.address().port,
    retry: `http://127.0.0.1:${retry.address().port}`,
    retryPort: retry.address().port,
    upstream: `http://127.0.0.1:${upstream.address().port}`,
    upstreamPort: upstream.address().port,
  };

  return {
    urls,
    ledger,
    registry,
    servers: { ingress, compressor, retry, upstream },
    metrics: { ingress: ingress.metrics, compressor: compressor.metrics, retry: retry.metrics, upstream: upstream.metrics ?? null },
    async close() {
      await Promise.all([closeServer(ingress), closeServer(compressor), closeServer(retry), closeServer(upstream)]);
    },
  };
}

export { FramingError };
