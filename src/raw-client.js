import net from 'node:net';
import { once } from 'node:events';

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function writeSharded(socket, payload, shardSize) {
  for (let offset = 0; offset < payload.length; offset += shardSize) {
    const chunk = payload.subarray(offset, Math.min(offset + shardSize, payload.length));
    if (!socket.write(chunk)) await once(socket, 'drain');
  }
}

export function rawExchange(port, payload, options = {}) {
  return new Promise((resolve, reject) => {
    const socket = net.connect({ host: '127.0.0.1', port });
    let buffer = Buffer.alloc(0);
    let settled = false;
    const timeoutMs = options.timeoutMs ?? 10000;
    const timer = setTimeout(() => fail(new Error(`raw exchange timeout after ${timeoutMs}ms, bytes=${buffer.length}`)), timeoutMs);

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
      if (!settled) fail(new Error(`raw socket closed before complete response: ${buffer.toString('latin1').slice(0, 200)}`));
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

function parseOneResponse(buffer) {
  const headerEnd = buffer.indexOf('\r\n\r\n');
  if (headerEnd === -1) return null;
  const headerText = buffer.subarray(0, headerEnd).toString('latin1');
  const lines = headerText.split('\r\n');
  const statusLine = lines[0];
  const headers = new Map();
  for (const line of lines.slice(1)) {
    const colon = line.indexOf(':');
    if (colon > 0) headers.set(line.slice(0, colon).toLowerCase(), line.slice(colon + 1).trim());
  }
  const contentLength = Number(headers.get('content-length') ?? 0);
  const bodyStart = headerEnd + 4;
  if (buffer.length < bodyStart + contentLength) return null;
  return {
    statusLine,
    status: Number(statusLine.split(' ')[1]),
    headers,
    body: buffer.subarray(bodyStart, bodyStart + contentLength),
    consumed: bodyStart + contentLength,
  };
}

export async function rawPipeline(port, wires, options = {}) {
  const payload = Buffer.concat(wires);
  return new Promise((resolve, reject) => {
    const socket = net.connect({ host: '127.0.0.1', port });
    let buffer = Buffer.alloc(0);
    const responses = [];
    let settled = false;
    const timer = setTimeout(() => fail(new Error(`pipeline timeout, responses=${responses.length}`)), options.timeoutMs ?? 15000);

    function fail(error) {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      reject(error);
    }

    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (responses.length < wires.length) {
        const response = parseOneResponse(buffer);
        if (!response) break;
        responses.push(response);
        buffer = buffer.subarray(response.consumed);
      }
      if (responses.length === wires.length) {
        settled = true;
        clearTimeout(timer);
        socket.destroy();
        resolve(responses);
      }
    });
    socket.on('error', reject);
    socket.on('connect', async () => {
      try {
        await writeSharded(socket, payload, options.shardSize ?? 64);
      } catch (error) {
        fail(error);
      }
    });
  });
}

export async function cancelPartialRequest(port, wire, prefixLength, options = {}) {
  await new Promise((resolve, reject) => {
    const socket = net.connect({ host: '127.0.0.1', port });
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error('cancel connect timeout'));
    }, 5000);
    socket.on('connect', () => {
      clearTimeout(timer);
      socket.write(wire.subarray(0, Math.min(prefixLength, wire.length)));
      setTimeout(() => {
        socket.destroy();
        resolve();
      }, options.destroyDelayMs ?? 20);
    });
    socket.on('error', reject);
  });
}
