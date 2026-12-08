import { startChain } from './chain.js';

function parseArgs(argv) {
  const options = {
    compressionMode: process.env.COMPRESSION_MODE ?? 'reencode',
    compressionEncoding: process.env.COMPRESSION_ENCODING ?? 'gzip',
    compressionLevel: Number(process.env.COMPRESSION_LEVEL ?? '1'),
    ingressProtocol: process.env.INGRESS_PROTOCOL ?? 'http1',
    upstreamProtocol: process.env.UPSTREAM_PROTOCOL ?? 'http1',
    memoryLimitBytes: Number(process.env.MEMORY_LIMIT_BYTES ?? 256 * 1024 * 1024),
    globalConcurrency: Number(process.env.GLOBAL_CONCURRENCY ?? 512),
    tenantConcurrency: Number(process.env.TENANT_CONCURRENCY ?? 128),
    maxBodyBytes: Number(process.env.MAX_BODY_BYTES ?? 16 * 1024 * 1024),
  };
  for (let index = 2; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === '--ingress-protocol') options.ingressProtocol = argv[++index];
    else if (arg === '--upstream-protocol') options.upstreamProtocol = argv[++index];
    else if (arg === '--compression-mode') options.compressionMode = argv[++index];
    else if (arg === '--compression-encoding') options.compressionEncoding = argv[++index];
    else if (arg === '--memory-limit-bytes') options.memoryLimitBytes = Number(argv[++index]);
  }
  return options;
}

const options = parseArgs(process.argv);
const chain = await startChain({
  ingressProtocol: options.ingressProtocol,
  upstreamProtocol: options.upstreamProtocol,
  maxBodyBytes: options.maxBodyBytes,
  registryOptions: {
    memoryLimitBytes: options.memoryLimitBytes,
    globalConcurrency: options.globalConcurrency,
    tenantConcurrency: options.tenantConcurrency,
  },
  compression: {
    mode: options.compressionMode,
    encoding: options.compressionEncoding,
    level: options.compressionLevel,
  },
});

process.stdout.write(`${JSON.stringify({ ready: true, urls: chain.urls, pid: process.pid })}\n`);

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  process.stdout.write(`${JSON.stringify({ shuttingDown: true, signal })}\n`);
  await chain.close();
  process.exit(0);
}

process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('unhandledRejection', (error) => {
  process.stderr.write(`unhandledRejection: ${error?.stack ?? error}\n`);
  process.exitCode = 1;
});
