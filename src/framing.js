import { STATUS_CODES } from 'node:http';

export const NEED_MORE = Symbol('need-more');

export class FramingError extends Error {
  constructor(code, message, options = {}) {
    super(message);
    this.name = 'FramingError';
    this.code = code;
    this.status = options.status ?? 400;
    this.offset = options.offset ?? null;
    this.stage = options.stage ?? null;
    this.ordinal = options.ordinal ?? null;
    this.details = options.details ?? {};
  }
}

const TOKEN_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const DIGITS_RE = /^[0-9]+$/;
const HEX_RE = /^[0-9a-fA-F]+$/;

export function isValidToken(value) {
  return typeof value === 'string' && TOKEN_RE.test(value);
}

function indexOfSequence(buffer, sequence, from = 0) {
  return buffer.indexOf(sequence, from);
}

function parseHeaderBlock(block, ordinal, limits) {
  const text = block.toString('latin1');
  const lines = text.split('\r\n');
  const requestLine = lines[0];
  const requestParts = requestLine.split(' ');

  if (requestParts.length !== 3 || !isValidToken(requestParts[0])) {
    throw new FramingError('invalid-request-line', 'Malformed HTTP request line', {
      stage: 'request-line',
      ordinal,
      details: { requestLine },
    });
  }

  const [method, target, version] = requestParts;
  if (version !== 'HTTP/1.0' && version !== 'HTTP/1.1') {
    throw new FramingError('unsupported-http-version', `Unsupported request version: ${version}`, {
      status: 505,
      stage: 'request-line',
      ordinal,
    });
  }
  if (target.length === 0 || target.includes(' ')) {
    throw new FramingError('invalid-request-target', 'Invalid HTTP request target', {
      stage: 'request-line',
      ordinal,
    });
  }

  const headers = [];
  const rawHeaders = [];
  let headerBytes = requestLine.length + 2;

  for (let index = 1; index < lines.length; index += 1) {
    const line = lines[index];
    headerBytes += line.length + 2;
    if (headerBytes > limits.maxHeaderBytes) {
      throw new FramingError('header-too-large', 'HTTP header block exceeds configured limit', {
        status: 431,
        stage: 'headers',
        ordinal,
      });
    }
    if (line.length === 0) {
      throw new FramingError('empty-header-line', 'Empty header line inside header block', {
        stage: 'headers',
        ordinal,
      });
    }
    if (line.startsWith(' ') || line.startsWith('\t')) {
      throw new FramingError('obs-fold-not-allowed', 'Header folding is not accepted', {
        stage: 'headers',
        ordinal,
      });
    }

    const colon = line.indexOf(':');
    if (colon <= 0) {
      throw new FramingError('invalid-header', `Malformed header: ${line.slice(0, 80)}`, {
        stage: 'headers',
        ordinal,
      });
    }

    const name = line.slice(0, colon);
    if (!isValidToken(name)) {
      throw new FramingError('invalid-header-name', `Invalid header name: ${name}`, {
        stage: 'headers',
        ordinal,
      });
    }
    const value = line.slice(colon + 1).replace(/^[ \t]+|[ \t]+$/g, '');
    headers.push([name.toLowerCase(), value]);
    rawHeaders.push([name, value]);
  }

  return { method, target, version, headers, rawHeaders, headerBytes };
}

function parseLengthHeaders(headers, ordinal) {
  const values = headers.filter(([name]) => name === 'content-length').map(([, value]) => value);
  if (values.length === 0) return { length: null, duplicates: 0 };

  const lengths = [];
  for (const value of values) {
    if (!DIGITS_RE.test(value)) {
      throw new FramingError('invalid-content-length', `Invalid Content-Length: ${value}`, {
        stage: 'headers',
        ordinal,
      });
    }
    lengths.push(BigInt(value));
  }

  const first = lengths[0];
  if (lengths.some((length) => length !== first)) {
    throw new FramingError('content-length-conflict', 'Conflicting Content-Length values', {
      stage: 'headers',
      ordinal,
      details: { values },
    });
  }

  if (first > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new FramingError('content-length-too-large', 'Content-Length exceeds safe integer range', {
      status: 413,
      stage: 'headers',
      ordinal,
    });
  }

  return { length: Number(first), duplicates: values.length - 1, values };
}

function parseTransferEncoding(headers, ordinal) {
  const values = headers.filter(([name]) => name === 'transfer-encoding').map(([, value]) => value);
  if (values.length === 0) return { chunked: false, codings: [] };

  const codings = [];
  for (const value of values) {
    for (const part of value.split(',')) {
      const coding = part.split(';')[0].replace(/^[ \t]+|[ \t]+$/g, '').toLowerCase();
      if (!coding || !TOKEN_RE.test(coding)) {
        throw new FramingError('invalid-transfer-encoding', `Invalid Transfer-Encoding: ${value}`, {
          stage: 'headers',
          ordinal,
        });
      }
      codings.push(coding);
    }
  }

  const unsupported = codings.filter((coding) => coding !== 'chunked');
  if (unsupported.length > 0) {
    throw new FramingError('unsupported-transfer-coding', `Unsupported transfer coding: ${unsupported.join(',')}`, {
      status: 501,
      stage: 'headers',
      ordinal,
      details: { codings },
    });
  }

  return { chunked: true, codings };
}

function parseTrailers(buffer, offset, limits, ordinal) {
  const trailers = [];
  let total = 0;

  while (true) {
    const eol = indexOfSequence(buffer, '\r\n', offset);
    if (eol === -1) return { needMore: true };
    const line = buffer.subarray(offset, eol).toString('latin1');
    total += line.length + 2;
    if (total > limits.maxHeaderBytes) {
      throw new FramingError('trailers-too-large', 'Trailer block exceeds header limit', {
        status: 431,
        stage: 'trailers',
        ordinal,
      });
    }
    if (line.length === 0) {
      return { trailers, endOffset: eol + 2 };
    }

    const colon = line.indexOf(':');
    if (colon <= 0) {
      throw new FramingError('invalid-trailer', `Malformed trailer: ${line.slice(0, 80)}`, {
        stage: 'trailers',
        ordinal,
      });
    }
    const name = line.slice(0, colon).toLowerCase();
    if (!isValidToken(name)) {
      throw new FramingError('invalid-trailer-name', `Invalid trailer name: ${name}`, {
        stage: 'trailers',
        ordinal,
      });
    }
    trailers.push([name, line.slice(colon + 1).trim()]);
    offset = eol + 2;
  }
}

function parseChunkedBody(buffer, start, limits, ordinal) {
  const chunks = [];
  let payloadLength = 0;
  let offset = start;

  while (true) {
    const sizeEol = indexOfSequence(buffer, '\r\n', offset);
    if (sizeEol === -1) return { needMore: true };
    const sizeLine = buffer.subarray(offset, sizeEol).toString('latin1');
    const sizeToken = sizeLine.split(';')[0].trim();
    if (!HEX_RE.test(sizeToken)) {
      throw new FramingError('malformed-chunk-size', `Invalid chunk size: ${sizeLine}`, {
        stage: 'chunk-size',
        offset,
        ordinal,
      });
    }

    const chunkSize = Number(BigInt(`0x${sizeToken}`));
    if (!Number.isSafeInteger(chunkSize) || chunkSize > limits.maxBodyBytes) {
      throw new FramingError('chunk-too-large', 'Chunk exceeds body limit', {
        status: 413,
        stage: 'chunk-size',
        offset,
        ordinal,
      });
    }

    const dataStart = sizeEol + 2;
    if (chunkSize === 0) {
      const trailers = parseTrailers(buffer, dataStart, limits, ordinal);
      if (trailers.needMore) return { needMore: true };
      return {
        payload: Buffer.concat(chunks, payloadLength),
        chunks,
        payloadLength,
        wireEnd: trailers.endOffset,
        trailers: trailers.trailers,
      };
    }

    const dataEnd = dataStart + chunkSize;
    const crlfEnd = dataEnd + 2;
    if (buffer.length < crlfEnd) return { needMore: true };
    if (buffer[dataEnd] !== 13 || buffer[dataEnd + 1] !== 10) {
      throw new FramingError('malformed-chunk-data-framing', 'Chunk data is not followed by CRLF', {
        stage: 'chunk-data',
        offset: dataEnd,
        ordinal,
      });
    }

    payloadLength += chunkSize;
    if (payloadLength > limits.maxBodyBytes) {
      throw new FramingError('body-too-large', 'Decoded chunked body exceeds limit', {
        status: 413,
        stage: 'chunk-data',
        ordinal,
      });
    }
    chunks.push(Buffer.from(buffer.subarray(dataStart, dataEnd)));
    offset = crlfEnd;
  }
}

export function parseOneRequest(buffer, options = {}, ordinal = 0) {
  const limits = {
    maxHeaderBytes: options.maxHeaderBytes ?? 16 * 1024,
    maxBodyBytes: options.maxBodyBytes ?? 16 * 1024 * 1024,
  };

  const headerEnd = indexOfSequence(buffer, '\r\n\r\n', 0);
  if (headerEnd === -1) {
    if (buffer.length > limits.maxHeaderBytes) {
      throw new FramingError('header-too-large', 'HTTP header block exceeds configured limit', {
        status: 431,
        stage: 'headers',
        ordinal,
      });
    }
    return NEED_MORE;
  }

  const headerBlock = buffer.subarray(0, headerEnd);
  const headerEndOffset = headerEnd + 4;
  const parsedHeaders = parseHeaderBlock(headerBlock, ordinal, limits);
  const lengthInfo = parseLengthHeaders(parsedHeaders.headers, ordinal);
  const transferInfo = parseTransferEncoding(parsedHeaders.headers, ordinal);

  if (lengthInfo.length !== null && transferInfo.chunked) {
    const chunked = parseChunkedBody(buffer, headerEndOffset, limits, ordinal);
    if (chunked === NEED_MORE || chunked.needMore) return NEED_MORE;
    throw new FramingError('content-length-transfer-encoding-conflict', 'Request contains both Content-Length and Transfer-Encoding: chunked', {
      stage: 'framing',
      offset: headerEndOffset,
      ordinal,
      details: {
        contentLength: lengthInfo.length,
        chunkWireEnd: chunked.wireEnd,
        decodedLength: chunked.payloadLength,
        nextOffset: chunked.wireEnd,
      },
    });
  }

  if (transferInfo.chunked) {
    const chunked = parseChunkedBody(buffer, headerEndOffset, limits, ordinal);
    if (chunked === NEED_MORE || chunked.needMore) return NEED_MORE;
    return {
      ordinal,
      ...parsedHeaders,
      headers: parsedHeaders.headers,
      framing: 'chunked',
      body: chunked.payload,
      bodyLength: chunked.payloadLength,
      trailers: chunked.trailers,
      startOffset: 0,
      headerEndOffset,
      nextOffset: chunked.wireEnd,
      wireLength: chunked.wireEnd,
      ambiguities: lengthInfo.duplicates > 0 ? ['duplicate-content-length'] : [],
    };
  }

  if (lengthInfo.length !== null) {
    const bodyStart = headerEndOffset;
    const bodyEnd = bodyStart + lengthInfo.length;
    if (lengthInfo.length > limits.maxBodyBytes) {
      throw new FramingError('body-too-large', 'Content-Length exceeds body limit', {
        status: 413,
        stage: 'body',
        ordinal,
      });
    }
    if (buffer.length < bodyEnd) return NEED_MORE;
    return {
      ordinal,
      ...parsedHeaders,
      headers: parsedHeaders.headers,
      framing: 'fixed',
      body: Buffer.from(buffer.subarray(bodyStart, bodyEnd)),
      bodyLength: lengthInfo.length,
      trailers: [],
      startOffset: 0,
      headerEndOffset,
      nextOffset: bodyEnd,
      wireLength: bodyEnd,
      ambiguities: lengthInfo.duplicates > 0 ? ['duplicate-content-length'] : [],
    };
  }

  return {
    ordinal,
    ...parsedHeaders,
    headers: parsedHeaders.headers,
    framing: 'none',
    body: Buffer.alloc(0),
    bodyLength: 0,
    trailers: [],
    startOffset: 0,
    headerEndOffset,
    nextOffset: headerEndOffset,
    wireLength: headerEndOffset,
    ambiguities: [],
  };
}

export class Http1RequestFramer {
  constructor(options = {}) {
    this.options = options;
    this.buffer = Buffer.alloc(0);
    this.completed = 0;
    this.fatal = null;
    this.closed = false;
  }

  feed(chunk) {
    if (this.fatal) return { requests: [], error: this.fatal };
    if (!chunk || chunk.length === 0) return { requests: [], error: null };
    this.buffer = this.buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buffer, chunk]);
    const requests = [];

    while (this.buffer.length > 0) {
      let request;
      try {
        request = parseOneRequest(this.buffer, this.options, this.completed);
      } catch (error) {
        if (error instanceof FramingError) {
          error.ordinal = this.completed;
          this.fatal = error;
          return { requests, error };
        }
        throw error;
      }

      if (request === NEED_MORE) break;
      requests.push(request);
      this.completed += 1;
      this.buffer = this.buffer.subarray(request.nextOffset);
    }

    return { requests, error: null };
  }

  finish() {
    this.closed = true;
    if (this.fatal) throw this.fatal;
    if (this.buffer.length === 0) return { requests: [], error: null };
    throw new FramingError('truncated-request', 'Connection ended before HTTP request boundary', {
      stage: 'tail',
      offset: 0,
      ordinal: this.completed,
      details: { remainingBytes: this.buffer.length },
    });
  }

  get bufferedBytes() {
    return this.buffer.length;
  }
}

export function parseRequests(bytes, options = {}) {
  const framer = new Http1RequestFramer(options);
  const fed = framer.feed(Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes));
  if (fed.error) throw fed.error;
  const finished = framer.finish();
  return [...fed.requests, ...finished.requests];
}

export function safeParseRequests(bytes, options = {}) {
  try {
    return { ok: true, requests: parseRequests(bytes, options), error: null };
  } catch (error) {
    return { ok: false, requests: [], error };
  }
}

export function encodeChunked(body, chunkSize = 64) {
  const buffer = Buffer.isBuffer(body) ? body : Buffer.from(body);
  if (buffer.length === 0) return Buffer.from('0\r\n\r\n');
  const parts = [];
  for (let offset = 0; offset < buffer.length; offset += chunkSize) {
    const chunk = buffer.subarray(offset, Math.min(offset + chunkSize, buffer.length));
    parts.push(Buffer.from(`${chunk.length.toString(16)}\r\n`, 'latin1'));
    parts.push(chunk);
    parts.push(Buffer.from('\r\n', 'latin1'));
  }
  parts.push(Buffer.from('0\r\n\r\n', 'latin1'));
  return Buffer.concat(parts);
}

export function encodeHttp1Message({
  method,
  target,
  version = 'HTTP/1.1',
  headers = [],
  body = Buffer.alloc(0),
  status,
  reason,
}) {
  const isResponse = typeof status === 'number';
  const startLine = isResponse
    ? `${version} ${status} ${reason ?? STATUS_CODES[status] ?? 'OK'}`
    : `${method} ${target} ${version}`;

  const normalized = new Map();
  let hasContentLength = false;
  for (const [name, value] of headers) {
    const lower = name.toLowerCase();
    if (lower === 'content-length') {
      hasContentLength = true;
      normalized.set(lower, ['Content-Length', String(value)]);
    } else {
      normalized.set(lower, [name, value]);
    }
  }
  if (!hasContentLength) normalized.set('content-length', ['Content-Length', String(body.length)]);

  const headerLines = [startLine];
  for (const [, [name, value]] of normalized) headerLines.push(`${name}: ${value}`);
  return Buffer.concat([
    Buffer.from(headerLines.join('\r\n') + '\r\n\r\n', 'latin1'),
    Buffer.isBuffer(body) ? body : Buffer.from(body),
  ]);
}
