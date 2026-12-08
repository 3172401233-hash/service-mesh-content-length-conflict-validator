import { startBaselineChain } from './baseline-chain.js';

const chain = await startBaselineChain({
  upstreamProtocol: process.env.UPSTREAM_PROTOCOL ?? 'http1',
});

process.stdout.write(`${JSON.stringify({ ready: true, urls: chain.urls, pid: process.pid })}\n`);

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  await chain.close();
  process.exit(0);
}

process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));
