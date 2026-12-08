# service-mesh-boundary-guard

面向多跳服务网格的 HTTP 消息边界与重试安全参考实现。它在真实本地 TCP/HTTP/2 链路上处理分片、`Content-Length`、`Transfer-Encoding: chunked`、压缩重编码、并发租户隔离、客户端取消和重试顺序，并用可重复运行的验收器证明：歧义漏检为零、跨请求字节污染为零、正常请求误拒率低于 0.5%，同时满足配对性能与固定内存上限门限。

项目只使用 Node.js 24 内置模块，无第三方依赖。

## 最新完整验收

运行 `npm run acceptance`（full profile，`--strict`，失败时退出码非零）后，`reports/acceptance-report.json` 记录完整机器可读结果。最近一次本机完整运行结果：

| 验收项 | 要求 | 实测 |
| --- | --- | --- |
| 可复现歧义请求漏检 | 0 | 42/42 被拒绝或识别，漏检 0，上游泄漏 0 |
| 跨请求字节污染 | 0 | H1 96、H2 24、并发隔离 240、流水线 32 全部 hash/租户一致 |
| 正常请求误拒率 | `< 0.5%` | 960 个统计内正常请求，拒绝 0，速率 0 |
| 取消半包提交 | 0 | 280 个 H1/H2 中途取消，上游记录 0，并发/内存计数归零 |
| 重试 body 一致性 | 每次尝试完整一致 | 37 个故障序列全部成功，含 503/500/连接重置和非幂等控制组 |
| 混合混沌 | 无污染/泄漏 | 600 并发正常负载与重试、取消同时运行，负载中位 `631.6 RPS`，错误 0、泄漏 0、unhandledRejection 0 |
| 吞吐 | `>=` 同拓扑基线 90% | 4 轮配对中位比 `1.373`，护栏链路中位 `831.5 RPS`，流式同跳基线 `657.1 RPS` |
| P99 附加延迟 | `<= 2 ms` | 11 轮低并发、交替顺序配对 P99 差值中位数 `-0.394 ms` |
| 缓冲区内存 | 固定上限 | 128 MiB 预算内峰值约 `157 KiB`，结束后 `usedBytes=0` |
| 自动化测试 | 全绿 | `npm test`：22 个 `node:test` 用例全部通过，含 fast 验收门限 |

这些数字来自当前共享开发机上的真实 loopback 子进程链路；性能比较使用相同四跳拓扑、相同 gzip 压缩和相同并发画像的流式基线，而不是直接比较单跳上游。

## 快速开始

要求 Node.js `>= 24.16.0`。

```bash
npm test
npm run acceptance:fast
npm run acceptance
npm run demo
```

- `npm test`：运行 `test/*.test.js`，包括边界状态机、真实 H1/H2 链路、取消/重试/租户隔离和 fast 验收门限。
- `npm run acceptance:fast`：约 10–20 秒的确定性混沌验收，输出 JSON 摘要并写 `reports/acceptance-report.json`。
- `npm run acceptance`：完整分片/取消/重试/负载矩阵；带 `--strict` 时任一 gate 失败返回非零。
- `npm run demo`：启动临时本地链路，演示正常 gzip 请求、`CL + TE` 歧义拒绝和一次 `503 -> retry`。

也可以启动长期链路进程：

```bash
node src/chain-server.js
# 输出第一行 JSON：{"ready":true,"urls":{"ingressPort":...,"compressorPort":...,"retryPort":...,"upstreamPort":...}}
```

可用环境变量：`INGRESS_PROTOCOL=http1|http2`、`UPSTREAM_PROTOCOL=http1|http2`、`COMPRESSION_MODE=reencode|compress|passthrough|identity`、`COMPRESSION_ENCODING=gzip|deflate|br`、`COMPRESSION_LEVEL=1`、`MEMORY_LIMIT_BYTES`、`GLOBAL_CONCURRENCY`、`TENANT_CONCURRENCY`、`MAX_BODY_BYTES`。

## 链路拓扑

```text
Client (raw H1 / Node H1 / HTTP/2)
        │  任意 TCP 分片、取消、流水线
        ▼
Ingress boundary guard (src/chain.js: createRawIngress / createHttp2Ingress)
        │  分片无关严格 framer；规范化为单一 Content-Length
        ▼
Compression sidecar (createCompressionSidecar)
        │  先解码既有编码，再按策略 gzip/deflate/br 重编码；重算边界
        ▼
Retry gateway (createRetryGateway)
        │  租户并发/内存预算；有界 replay body；幂等键与重试分类
        ▼
Upstream verifier (createUpstreamServer, H1 or H2)
        │  记录 tenant/request/attempt、wire/decoded SHA-256、故障注入
```

每一跳都是监听 `127.0.0.1` 随机端口的真实 TCP/HTTP 服务；性能阶段的 guarded 与 baseline 分别启动独立子进程。

## 核心保证

- **分片无关边界**：`src/framing.js` 的增量状态机按 `\r\n\r\n`、`Content-Length`、chunk size、chunk data、trailer 和结束偏移推进；任意 1 字节分片与一次性输入得到相同消息。
- **歧义零漏检**：重复/冲突 `Content-Length`、非法长度、`Content-Length + Transfer-Encoding: chunked`、不支持的 transfer coding、截断 CL/chunk、错误 chunk CRLF 都会产生稳定错误码并返回 4xx/5xx、关闭连接；不会把半条消息转发给下一跳。
- **残留字节不跨请求**：framer 只消费当前消息的精确 `nextOffset`，剩余字节留在同一连接解析器中；流水线请求按顺序生成和响应。
- **HTTP/2 流隔离**：使用 Node 内置 `node:http2`；每个 stream 独立 body、取消和长度校验，禁止 HTTP/2 使用 chunked `Transfer-Encoding`，长度不匹配即拒绝。
- **压缩不破坏边界**：压缩 sidecar 不会在已压缩字节上盲目再压；`reencode` 先按 `Content-Encoding` 链解码，再生成新编码和新 `Content-Length`。上游按编码解码后用 SHA-256 验证逻辑 payload。
- **取消传播**：原始 socket/H2 stream 取消会 abort 入口到 compression、retry、upstream 的 `AbortController`；中途 body 未完整解析时根本不会提交请求；所有阶段在 `finally` 释放预算和控制器。
- **重试不重复消费流**：retry gateway 先取得完整、有界、按租户隔离的 body 表示；每次 attempt 都创建新请求并发送同一完整 Buffer。仅对连接重置/拒绝、超时、408/429/5xx 等可重试错误，以及幂等方法或 `Idempotency-Key` 重试；非幂等 POST 无键时只尝试一次。
- **租户隔离**：`TenantRegistry` 维护全局/单租户并发信号量和 `ByteBudget`；所有账本记录带 `tenantId/requestId`，测试用唯一 marker 和 hash 检查跨租户/跨请求污染。
- **固定内存上限**：`ByteBudget` 对在途 body 字节记账，超过 `MEMORY_LIMIT_BYTES` 直接拒绝或等待预算；所有读取路径在成功/失败后释放。验收断言结束时 `usedBytes=0`，峰值不超过配置上限。
- **性能不依靠关压缩/降并发**：所有性能和混沌画像默认开启 gzip 重编码，并使用 16/32/64 并发；内部 HTTP 客户端使用 keep-alive 连接池，服务 socket 启用 `TCP_NODELAY`。

## 验收场景

- `test/framing.test.js`：CL/chunked 分片不变性、随机分片、流水线、CL+TE 冲突、重复/非法 CL、截断和畸形 chunk。
- `test/chain.test.js`：真实 H1/H2 链路、原始分片 chunked、21 个歧义分片组合、72 并发租户隔离、中途取消、跨跳取消清理、503/重置重试、非幂等控制组、H2 入口/上游、内存预算拒绝。
- `test/acceptance-gates.test.js`：直接运行 fast acceptance，并断言七个 gate 全部通过。
- `src/acceptance.js`：完整矩阵包括 96 个 H1 正确性请求、24 个 H2 请求、42 个歧义分片、32 条流水线、240 个并发污染请求、280 个取消、37 个重试序列、600 个混合负载，以及配对性能/内存门限。

故障注入通过测试头驱动，例如：

- `x-test-fault: status-503:2`：前两次返回 503，第三次成功。
- `x-test-fault: status-500:2`：前两次返回 500。
- `x-test-fault: reset-after-body:1`：上游读完 body 后重置连接。
- `x-test-delay-ms: 1000`：在上游记录完整 body 后延迟，用于取消传播时序。

上游还提供仅用于本地验收的 `GET /__admin/records`、`POST /__admin/reset` 和 `GET /__admin/metrics`。

## 目录

- `src/framing.js`：HTTP/1.1 增量边界状态机、错误码、报文编码和 chunked 编码。
- `src/runtime.js`：有界字节预算、租户并发注册、压缩链、HTTP/1.1 与 HTTP/2 客户端、重试分类。
- `src/chain.js`：上游验证器、重试网关、压缩 sidecar、原始 H1 入口、H2 入口和链路装配。
- `src/baseline-chain.js`：同四跳、同压缩的流式基线，用于配对 SLA 对照。
- `src/load.js`：确定性并发负载、延迟百分位和 RPS 统计。
- `src/raw-client.js`：任意分片 raw HTTP 交换、流水线响应解析和中途取消。
- `src/acceptance.js`：fast/full 验收编排、门限计算和 JSON 报告。
- `src/chain-server.js`、`src/baseline-server.js`：可独立启动的真实链路/基线进程。
- `scripts/acceptance.js`、`scripts/demo.js`：CLI 入口。
- `test/`：`node:test` 用例。
- `reports/acceptance-report.json`：最近一次完整验收报告。

## 作为库使用

```js
import { startChain } from './src/chain.js';
import { Http1RequestFramer } from './src/framing.js';

const chain = await startChain({
  compression: { mode: 'reencode', encoding: 'gzip', level: 1 },
  registryOptions: { memoryLimitBytes: 64 * 1024 * 1024 },
  retry: { maxAttempts: 3, retryBaseDelayMs: 1 },
});

// chain.urls.ingressPort is a real loopback TCP port.
// chain.ledger.list({ requestId }) contains upstream verifier records.
await chain.close();
```

`Http1RequestFramer` 也可以单独用于任意字节流：`feed(chunk)` 返回已完成请求或稳定的 `FramingError`，`finish()` 用于识别连接结束时的截断。

## 生产集成说明

本仓库是可执行的参考实现和验收 harness，不是直接替换 Envoy/NGINX/服务网格数据面的生产代理。接入真实环境时，应把同一套边界决策放到实际代理的 header/body 状态机中，并将 `ByteBudget`、租户配额、取消传播和重试账本映射到生产连接池、流式压缩器和幂等存储。所有服务默认只绑定 loopback；故障管理端点不得在未鉴权的生产网络暴露。
