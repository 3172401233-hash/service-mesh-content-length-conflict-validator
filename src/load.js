import http from 'node:http';
import { performance } from 'node:perf_hooks';

export function percentile(values, percentile) {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((left, right) => left - right);
  const index = Math.min(sorted.length - 1, Math.max(0, Math.floor((sorted.length - 1) * percentile)));
  return sorted[index];
}

export function median(values) {
  return percentile(values, 0.5);
}

export function mulberry32(seed) {
  let state = seed >>> 0;
  return function random() {
    state += 0x6D2B79F5;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

function postOnce(port, path, headers, body, agent, timeoutMs = 15000) {
  return new Promise((resolve, reject) => {
    const request = http.request({
      host: '127.0.0.1',
      port,
      path,
      method: 'POST',
      agent,
      headers,
    }, (response) => {
      response.resume();
      response.on('end', () => resolve(response.statusCode ?? 0));
      response.on('error', reject);
    });
    request.on('error', reject);
    request.setTimeout(timeoutMs, () => request.destroy(new Error('load request timeout')));
    request.end(body);
  });
}

export async function runLoad(port, options = {}) {
  const total = options.total ?? 500;
  const concurrency = options.concurrency ?? 16;
  const minSize = options.minSize ?? 256;
  const maxSize = options.maxSize ?? 1024;
  const seed = options.seed ?? 69614;
  const label = options.label ?? 'load';
  const tenant = options.tenant ?? 'perf';
  const random = mulberry32(seed);
  const agent = new http.Agent({
    keepAlive: true,
    keepAliveMsecs: 1000,
    maxSockets: concurrency,
    maxFreeSockets: concurrency,
    scheduling: 'lifo',
  });
  const latencies = [];
  const errors = [];
  let nextIndex = 0;
  let completed = 0;
  const started = performance.now();

  async function worker() {
    while (true) {
      const index = nextIndex += 1;
      if (index > total) return;
      const size = minSize + Math.floor(random() * (maxSize - minSize + 1));
      const body = Buffer.alloc(size, 97 + (index % 26));
      const requestId = `${label}-${seed}-${index}`;
      const startedAt = performance.now();
      try {
        const status = await postOnce(port, '/load', {
          'content-type': 'application/octet-stream',
          'content-length': String(body.length),
          'x-tenant-id': tenant,
          'x-request-id': requestId,
        }, body, agent);
        if (status !== 200) errors.push({ requestId, status });
      } catch (error) {
        errors.push({ requestId, code: error.code ?? error.name, message: error.message });
      } finally {
        latencies.push(performance.now() - startedAt);
        completed += 1;
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const elapsedSeconds = (performance.now() - started) / 1000;
  agent.destroy();

  return {
    label,
    total,
    completed,
    errors: errors.length,
    errorSamples: errors.slice(0, 10),
    elapsedSeconds,
    rps: total / elapsedSeconds,
    p50Ms: percentile(latencies, 0.5),
    p99Ms: percentile(latencies, 0.99),
    p999Ms: percentile(latencies, 0.999),
    maxMs: Math.max(...latencies),
  };
}
