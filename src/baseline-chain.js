import http from 'node:http';
import zlib from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { createUpstreamServer, UpstreamLedger } from './chain.js';

const baselineAgent = new http.Agent({
  keepAlive: true,
  keepAliveMsecs: 1000,
  maxSockets: 512,
  maxFreeSockets: 128,
  scheduling: 'lifo',
});

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve(server));
  });
}

function closeServer(server) {
  return new Promise((resolve) => {
    if (!server || server.listening === false) return resolve();
    server.close(() => resolve());
    server.closeAllConnections?.();
  });
}

function pipeProxy({ nextUrl, compress = false }) {
  return http.createServer((req, res) => {
    const controller = new AbortController();
    res.on('close', () => {
      if (!res.writableFinished) controller.abort();
    });

    const headers = { ...req.headers };
    delete headers.host;
    delete headers.connection;
    if (compress) {
      delete headers['content-length'];
      headers['content-encoding'] = 'gzip';
    }

    const targetUrl = new URL(nextUrl);
    const outgoing = http.request(targetUrl, {
      method: req.method,
      headers,
      agent: baselineAgent,
      signal: controller.signal,
    });

    outgoing.on('response', (upstreamResponse) => {
      res.writeHead(upstreamResponse.statusCode ?? 502, upstreamResponse.headers);
      pipeline(upstreamResponse, res).catch(() => res.destroy());
    });
    outgoing.on('error', () => {
      if (!res.headersSent) {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'baseline-proxy-error' } }));
      } else {
        res.destroy();
      }
    });

    const requestPipeline = compress
      ? pipeline(req, zlib.createGzip({ level: 1 }), outgoing)
      : pipeline(req, outgoing);
    requestPipeline.catch(() => {
      if (!res.headersSent) {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'baseline-pipeline-error' } }));
      } else {
        res.destroy();
      }
    });
  });
}

export async function startBaselineChain(options = {}) {
  const ledger = options.ledger ?? new UpstreamLedger();
  const upstream = createUpstreamServer({ ledger, protocol: options.upstreamProtocol ?? 'http1' });
  await listen(upstream);

  const retry = pipeProxy({ nextUrl: `http://127.0.0.1:${upstream.address().port}`, compress: false });
  await listen(retry);
  const compressor = pipeProxy({ nextUrl: `http://127.0.0.1:${retry.address().port}`, compress: true });
  await listen(compressor);
  const ingress = pipeProxy({ nextUrl: `http://127.0.0.1:${compressor.address().port}`, compress: false });
  await listen(ingress);

  return {
    urls: { ingressPort: ingress.address().port, ingress: `http://127.0.0.1:${ingress.address().port}` },
    ledger,
    async close() {
      await Promise.all([closeServer(ingress), closeServer(compressor), closeServer(retry), closeServer(upstream)]);
    },
  };
}
