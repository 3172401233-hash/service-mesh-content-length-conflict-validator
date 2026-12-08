import crypto from 'node:crypto';
import http from 'node:http';
import http2 from 'node:http2';
import zlib from 'node:zlib';
import { promisify } from 'node:util';

const gzipAsync = promisify(zlib.gzip);
const gunzipAsync = promisify(zlib.gunzip);
const deflateAsync = promisify(zlib.deflate);
const inflateAsync = promisify(zlib.inflate);
const inflateRawAsync = promisify(zlib.inflateRaw);
const brotliCompressAsync = promisify(zlib.brotliCompress);
const brotliDecompressAsync = promisify(zlib.brotliDecompress);

const SYNC_CODEC_LIMIT_BYTES = 64 * 1024;

export const httpAgentStats = { createdConnections: 0 };

const sharedHttpAgent = new http.Agent({
  keepAlive: true,
  keepAliveMsecs: 1000,
  maxSockets: 256,
  maxFreeSockets: 64,
  scheduling: 'lifo',
});
const originalCreateConnection = sharedHttpAgent.createConnection.bind(sharedHttpAgent);
sharedHttpAgent.createConnection = (options, callback) => {
  httpAgentStats.createdConnections += 1;
  const socket = originalCreateConnection(options, callback);
  socket.setNoDelay?.(true);
  return socket;
};

export class LimitExceededError extends Error {
  constructor(message, code = 'memory-limit-exceeded') {
    super(message);
    this.name = 'LimitExceededError';
    this.code = code;
  }
}

export class BodyLimitError extends Error {
  constructor(message) {
    super(message);
    this.name = 'BodyLimitError';
    this.code = 'body-too-large';
    this.status = 413;
  }
}

export class CompressionError extends Error {
  constructor(message, code = 'compression-error', status = 400) {
    super(message);
    this.name = 'CompressionError';
    this.code = code;
    this.status = status;
  }
}

export function createId(prefix = 'req') {
  return `${prefix}_${crypto.randomBytes(12).toString('base64url')}`;
}

export function sha256(buffer) {
  return crypto.createHash('sha256').update(buffer).digest('hex');
}

export class ByteBudget {
  constructor(limitBytes) {
    this.limitBytes = limitBytes;
    this.usedBytes = 0;
    this.peakBytes = 0;
    this.waiters = [];
  }

  reserve(bytes) {
    if (bytes > this.limitBytes) {
      throw new LimitExceededError(`Requested ${bytes} bytes exceeds fixed buffer limit ${this.limitBytes}`);
    }
    if (this.usedBytes + bytes > this.limitBytes) {
      throw new LimitExceededError(`Buffer budget exhausted: used=${this.usedBytes}, requested=${bytes}, limit=${this.limitBytes}`);
    }
    this.usedBytes += bytes;
    this.peakBytes = Math.max(this.peakBytes, this.usedBytes);
    return () => this.release(bytes);
  }

  async acquire(bytes, signal) {
    if (bytes > this.limitBytes) {
      throw new LimitExceededError(`Requested ${bytes} bytes exceeds fixed buffer limit ${this.limitBytes}`);
    }
    if (this.usedBytes + bytes <= this.limitBytes) {
      const release = this.reserve(bytes);
      return release;
    }

    return new Promise((resolve, reject) => {
      const waiter = {
        bytes,
        resolve,
        reject,
        onAbort: null,
      };
      waiter.onAbort = () => {
        const index = this.waiters.indexOf(waiter);
        if (index !== -1) this.waiters.splice(index, 1);
        const error = new Error('Budget acquisition aborted');
        error.name = 'AbortError';
        reject(error);
      };
      if (signal) {
        if (signal.aborted) return waiter.onAbort();
        signal.addEventListener('abort', waiter.onAbort, { once: true });
      }
      this.waiters.push(waiter);
    });
  }

  release(bytes) {
    this.usedBytes = Math.max(0, this.usedBytes - bytes);
    this.pump();
  }

  pump() {
    while (this.waiters.length > 0) {
      const waiter = this.waiters[0];
      if (this.usedBytes + waiter.bytes > this.limitBytes) break;
      this.waiters.shift();
      if (waiter.signal) waiter.signal.removeEventListener('abort', waiter.onAbort);
      const release = this.reserve(waiter.bytes);
      waiter.resolve(release);
    }
  }

  snapshot() {
    return {
      limitBytes: this.limitBytes,
      usedBytes: this.usedBytes,
      peakBytes: this.peakBytes,
      waiting: this.waiters.length,
    };
  }
}

class Semaphore {
  constructor(maxConcurrent) {
    this.maxConcurrent = Math.max(1, maxConcurrent);
    this.active = 0;
    this.queue = [];
    this.peakActive = 0;
  }

  async acquire(signal) {
    if (this.active < this.maxConcurrent) {
      this.active += 1;
      this.peakActive = Math.max(this.peakActive, this.active);
      return;
    }

    await new Promise((resolve, reject) => {
      const waiter = { resolve, reject, onAbort: null };
      waiter.onAbort = () => {
        const index = this.queue.indexOf(waiter);
        if (index !== -1) this.queue.splice(index, 1);
        const error = new Error('Concurrency acquisition aborted');
        error.name = 'AbortError';
        reject(error);
      };
      if (signal) {
        if (signal.aborted) return waiter.onAbort();
        signal.addEventListener('abort', waiter.onAbort, { once: true });
      }
      this.queue.push(waiter);
    });
    this.active += 1;
    this.peakActive = Math.max(this.peakActive, this.active);
  }

  release() {
    this.active -= 1;
    const next = this.queue.shift();
    if (next) next.resolve();
  }

  snapshot() {
    return { maxConcurrent: this.maxConcurrent, active: this.active, waiting: this.queue.length, peakActive: this.peakActive };
  }
}

export class TenantRegistry {
  constructor(options = {}) {
    this.globalConcurrency = options.globalConcurrency ?? 512;
    this.tenantConcurrency = options.tenantConcurrency ?? 128;
    this.budget = new ByteBudget(options.memoryLimitBytes ?? 256 * 1024 * 1024);
    this.globalGate = new Semaphore(this.globalConcurrency);
    this.tenants = new Map();
    this.requests = 0;
    this.rejected = 0;
    this.aborted = 0;
  }

  tenantState(tenantId) {
    const key = tenantId || 'default';
    let state = this.tenants.get(key);
    if (!state) {
      state = {
        id: key,
        gate: new Semaphore(this.tenantConcurrency),
        requests: 0,
        success: 0,
        rejected: 0,
        aborted: 0,
        bytes: 0,
      };
      this.tenants.set(key, state);
    }
    return state;
  }

  async withTenant(tenantId, signal, callback) {
    const tenant = this.tenantState(tenantId);
    this.requests += 1;
    tenant.requests += 1;
    await this.globalGate.acquire(signal);
    try {
      await tenant.gate.acquire(signal);
      try {
        return await callback(tenant);
      } finally {
        tenant.gate.release();
      }
    } catch (error) {
      if (error?.name === 'AbortError') {
        this.aborted += 1;
        tenant.aborted += 1;
      } else {
        this.rejected += 1;
        tenant.rejected += 1;
      }
      throw error;
    } finally {
      this.globalGate.release();
    }
  }

  snapshot() {
    return {
      requests: this.requests,
      rejected: this.rejected,
      aborted: this.aborted,
      global: this.globalGate.snapshot(),
      memory: this.budget.snapshot(),
      tenants: [...this.tenants.values()].map((tenant) => ({
        id: tenant.id,
        requests: tenant.requests,
        success: tenant.success,
        rejected: tenant.rejected,
        aborted: tenant.aborted,
        concurrency: tenant.gate.snapshot(),
      })),
    };
  }
}

export async function readBody(stream, options = {}) {
  const maxBytes = options.maxBytes ?? 16 * 1024 * 1024;
  const budget = options.budget ?? null;
  const chunks = [];
  let size = 0;
  let accounted = 0;

  try {
    for await (const chunk of stream) {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      size += buffer.length;
      if (size > maxBytes) {
        throw new BodyLimitError(`Request body exceeds max ${maxBytes} bytes`);
      }
      if (budget) {
        budget.reserve(buffer.length);
        accounted += buffer.length;
      }
      chunks.push(buffer);
    }
  } catch (error) {
    if (budget && accounted > 0) budget.release(accounted);
    throw error;
  }

  return {
    body: Buffer.concat(chunks, size),
    bytes: size,
    release: () => {
      if (budget && accounted > 0) budget.release(accounted);
    },
  };
}

export function parseEncodingList(value) {
  if (!value) return [];
  return String(value)
    .split(',')
    .map((part) => part.split(';')[0].trim().toLowerCase())
    .filter(Boolean);
}

export async function decodeEncoding(body, encodingHeader) {
  const encodings = parseEncodingList(encodingHeader);
  let result = body;
  for (const encoding of [...encodings].reverse()) {
    try {
      if (encoding === 'identity') continue;
      const useSync = result.length <= SYNC_CODEC_LIMIT_BYTES;
      if (encoding === 'gzip' || encoding === 'x-gzip') {
        result = useSync ? zlib.gunzipSync(result) : await gunzipAsync(result);
      } else if (encoding === 'deflate') {
        if (useSync) {
          try {
            result = zlib.inflateSync(result);
          } catch {
            result = zlib.inflateRawSync(result);
          }
        } else {
        try {
          result = await inflateAsync(result);
        } catch {
          result = await inflateRawAsync(result);
        }
        }
      } else if (encoding === 'br') result = await brotliDecompressAsync(result);
      else throw new CompressionError(`Unsupported Content-Encoding: ${encoding}`, 'unsupported-content-encoding', 415);
    } catch (error) {
      if (error instanceof CompressionError) throw error;
      throw new CompressionError(`Corrupt ${encoding} body: ${error.message}`, 'corrupt-compression', 400);
    }
  }
  return result;
}

export async function encodeEncoding(body, encoding, options = {}) {
  const level = options.level ?? 1;
  if (!encoding || encoding === 'identity') return body;
  const useSync = body.length <= SYNC_CODEC_LIMIT_BYTES;
  if (encoding === 'gzip' || encoding === 'x-gzip') {
    return useSync ? zlib.gzipSync(body, { level, mtime: 0 }) : gzipAsync(body, { level, mtime: 0 });
  }
  if (encoding === 'deflate') return deflateAsync(body, { level });
  if (encoding === 'br') {
    const params = { [zlib.constants.BROTLI_PARAM_QUALITY]: 1 };
    return useSync ? zlib.brotliCompressSync(body, { params }) : brotliCompressAsync(body, { params });
  }
  throw new CompressionError(`Unsupported Content-Encoding: ${encoding}`, 'unsupported-content-encoding', 415);
}

export async function applyCompressionPolicy(body, headers, policy) {
  const currentEncoding = headers.find(([name]) => name === 'content-encoding')?.[1] ?? null;
  const mode = policy?.mode ?? 'passthrough';

  if (mode === 'passthrough') {
    return { body, encoding: currentEncoding, reencoded: false };
  }

  if (mode === 'compress') {
    const targetEncoding = policy.encoding ?? 'gzip';
    if (currentEncoding && parseEncodingList(currentEncoding).length > 0) {
      const decoded = await decodeEncoding(body, currentEncoding);
      return { body: await encodeEncoding(decoded, targetEncoding, policy), encoding: targetEncoding, reencoded: true };
    }
    return { body: await encodeEncoding(body, targetEncoding, policy), encoding: targetEncoding, reencoded: true };
  }

  if (mode === 'reencode') {
    const targetEncoding = policy.encoding ?? 'gzip';
    const decoded = currentEncoding ? await decodeEncoding(body, currentEncoding) : body;
    return { body: await encodeEncoding(decoded, targetEncoding, policy), encoding: targetEncoding, reencoded: true };
  }

  if (mode === 'identity') {
    const decoded = currentEncoding ? await decodeEncoding(body, currentEncoding) : body;
    return { body: decoded, encoding: null, reencoded: currentEncoding !== null };
  }

  throw new CompressionError(`Unknown compression policy: ${mode}`, 'invalid-compression-policy', 500);
}

export function httpRequest({ url, method = 'GET', headers = {}, body = null, signal = null, timeoutMs = 0 }) {
  return new Promise((resolve, reject) => {
    const target = new URL(url);
    const request = http.request(
      {
        hostname: target.hostname,
        port: target.port || 80,
        path: `${target.pathname}${target.search}`,
        method,
        headers,
        signal: signal ?? undefined,
        agent: sharedHttpAgent,
      },
      (response) => {
        const chunks = [];
        let size = 0;
        response.on('data', (chunk) => {
          size += chunk.length;
          chunks.push(chunk);
        });
        response.on('end', () => {
          resolve({
            status: response.statusCode ?? 0,
            headers: response.headers,
            body: Buffer.concat(chunks, size),
          });
        });
        response.on('error', reject);
      },
    );

    request.on('error', reject);
    let timer = null;
    if (timeoutMs > 0) {
      timer = setTimeout(() => request.destroy(new Error(`HTTP request timeout after ${timeoutMs}ms`)), timeoutMs);
      timer.unref?.();
      request.on('close', () => clearTimeout(timer));
    }
    if (signal) {
      signal.addEventListener('abort', () => request.destroy(), { once: true });
    }
    if (body) request.end(body);
    else request.end();
  });
}

export function isRetryableTransportError(error) {
  const codes = new Set(['ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'ETIMEDOUT', 'EAI_AGAIN', 'ENOTFOUND', 'EHOSTUNREACH', 'EPROTO']);
  return Boolean(error && (codes.has(error.code) || /socket hang up|other side closed|aborted/i.test(error.message ?? '')));
}

export function http2Request({ url, method = 'GET', headers = {}, body = null, signal = null, timeoutMs = 0 }) {
  return new Promise((resolve, reject) => {
    const client = http2.connect(url);
    let settled = false;
    let timer = null;

    const finish = (error, value) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (signal) signal.removeEventListener('abort', onAbort);
      client.close();
      if (error) reject(error);
      else resolve(value);
    };

    const onAbort = () => {
      const error = new Error('HTTP/2 request aborted');
      error.name = 'AbortError';
      client.destroy(error);
      finish(error);
    };
    if (signal) {
      if (signal.aborted) return onAbort();
      signal.addEventListener('abort', onAbort, { once: true });
    }
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        const error = new Error(`HTTP/2 request timeout after ${timeoutMs}ms`);
        client.destroy(error);
        finish(error);
      }, timeoutMs);
      timer.unref?.();
    }

    client.on('error', (error) => finish(error));
    const requestHeaders = { ':method': method, ...headers };
    const request = client.request(requestHeaders);
    request.on('error', (error) => finish(error));

    const chunks = [];
    let size = 0;
    request.on('response', (responseHeaders) => {
      request.on('data', (chunk) => {
        size += chunk.length;
        chunks.push(chunk);
      });
      request.on('end', () => {
        finish(null, {
          status: Number(responseHeaders[':status'] ?? 0),
          headers: responseHeaders,
          body: Buffer.concat(chunks, size),
        });
      });
    });
    if (body) request.end(body);
    else request.end();
  });
}

export function isRetryableStatus(status) {
  return status === 408 || status === 429 || status === 500 || status === 502 || status === 503 || status === 504;
}

export function errorResponse(status, code, message, extra = {}) {
  return {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8', 'x-boundary-error': code },
    body: Buffer.from(JSON.stringify({ error: { code, message, ...extra } })),
  };
}

export function parseFaultHeader(value) {
  if (!value) return null;
  const [name, countText] = String(value).split(':');
  const count = Number.parseInt(countText ?? '1', 10);
  return { name: name.trim(), count: Number.isFinite(count) ? count : 1 };
}
