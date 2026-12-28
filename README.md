# avro-ipc

Apache Avro 1.12.0 RPC (IPC) protocol library written in MoonBit (`Hhsqoo/avro_ipc`).

## Overview

`avro-ipc` implements the Apache Avro 1.12.0 IPC specification in pure MoonBit, with native stateless HTTP and stateful TCP Socket transports built on `moonbitlang/async`:

- **Binary Datum Codec & Cryptographic/Rabin Hashing (`codec`)**: ZigZag varint `int`/`long`, IEEE 754 little-endian `float`/`double`, length-prefixed `bytes`, UTF-8 validated `string`, `fixed`, `boolean`, `null`, RFC 1321 **MD5**, Apache Avro **CRC-64-AVRO** Rabin fingerprint, and FIPS 180-4 **SHA-256**.
- **Schema, Datum, Logical Types & Single-Object Encoding (`schema`)**: Full Avro schema parser (`record`, `error`, `enum`, `array`, `map`, `union`, `fixed`, recursive named types, namespace inheritance, aliases, defaults), binary datum encoding/decoding (including negative block counts with byte-size prefixes), complete Reader/Writer **Schema Resolution**, **Parsing Canonical Form** (`to_canonical_json`) & schema fingerprints (CRC-64-AVRO / MD5 / SHA-256), **Single-Object Encoding** (`[0xC3, 0x01]` + 8-byte LE CRC-64-AVRO + datum), **Logical Types** (`date`, `time-millis`, `time-micros`, `timestamp-*`, `local-timestamp-*`, `uuid`, `decimal`, `duration`) with `validate_logical_datum`, **Avro JSON Datum** encoding/decoding (including tagged unions), and configurable `DecodeLimits` (`max_nesting_depth`, `max_collection_items`, `max_bytes_length`).
- **Protocol Declarations & Compatibility Checker (`protocol`)**: `.avpr` parser and validator (including `one-way` constraints), effective error union construction (index `0` reserved for `"string"` system errors), canonical JSON rendering, 16-byte MD5 protocol hashing, `ProtocolCache`, and structured `check_schema_compatibility` / `check_protocol_compatibility` static analyzers (with cycle-safe recursive schema support).
- **Message Framing & Streaming Limits (`framing`)**: 4-byte big-endian multi-buffer framing terminated by a zero-length buffer, configurable multi-chunk encoding, `FrameLimits` (`max_frame_bytes`, `max_chunk_bytes`, `max_chunks`), and incremental `try_decode_frame_with_limits` that rejects negative or oversized length headers before allocating buffers.
- **IPC Session Engine, Interceptors & Metrics (`ipc`)**: I/O-agnostic `RpcServer`, `ServerSession`, and `ClientSession` implementing `HandshakeRequest`/`HandshakeResponse` (`BOTH`, `CLIENT`, `NONE` with bounded `max_handshake_retries` protection), stateless and stateful modes, empty-name `""` ping, `one-way` semantics, request/response Schema Resolution, **RPC Interceptors** (`ServerInterceptor` with `before_call` / `after_call` / `on_error` and `ClientInterceptor` with `before_send` / `after_receive`), and `SessionMetrics`.
- **Stateless HTTP Transport (`http`, native target)**: `AvroHttpServer` and `AvroHttpClient` using `POST` with `Content-Type: avro/binary`, returning HTTP `200 OK` for both normal and Avro error responses per specification, `405` for non-POST, `400` for malformed frames, and `413` when exceeding `FrameLimits`.
- **Stateful TCP Socket Transport (`socket`, native target)**: `AvroSocketServer` and `AvroSocketClient` over persistent TCP connections using incremental length-prefixed framing — performs the Avro handshake once per connection, omits handshake headers on subsequent RPCs, and suppresses responses on established stateful `one-way` messages.

## Scope & Non-Goals

This library focuses strictly on the Avro 1.12.0 RPC (IPC) protocol and its HTTP / TCP Socket transports. The following are intentionally out of scope:

- Schema Registry integration
- Static code generation from `.avpr`/`.avsc` files
- Apache Kafka integration

## Package Layout

| Package | Targets | Responsibility |
| --- | --- | --- |
| `Hhsqoo/avro_ipc` | all | Top-level convenience facade |
| `Hhsqoo/avro_ipc/codec` | all | Binary primitives, MD5, CRC-64-AVRO, and SHA-256 |
| `Hhsqoo/avro_ipc/schema` | all | Schema AST/parser, Datum codec, Schema Resolution, Canonical Form, Single-Object Encoding, Logical Types, Avro JSON Datum, `DecodeLimits` |
| `Hhsqoo/avro_ipc/protocol` | all | `.avpr` parser, canonical JSON, MD5 `ProtocolCache`, Schema/Protocol compatibility checker |
| `Hhsqoo/avro_ipc/framing` | all | 4-byte big-endian multi-buffer framing, `FrameLimits`, incremental streaming decoder |
| `Hhsqoo/avro_ipc/ipc` | all | Handshake, call/response wire format, stateless/stateful sessions, RPC interceptors, `SessionMetrics` |
| `Hhsqoo/avro_ipc/http` | native | Stateless HTTP `POST` (`avro/binary`) client and server |
| `Hhsqoo/avro_ipc/socket` | native | Stateful TCP Socket transceiver (`AvroSocketServer` / `AvroSocketClient`) |
| `Hhsqoo/avro_ipc/demo` | native | Runnable end-to-end HTTP + Stateful TCP Socket + Interceptor RPC demo |
| `Hhsqoo/avro_ipc/bench` | native | Runnable loopback HTTP vs. Stateful TCP Socket throughput/latency benchmark |

## Installation

Requires MoonBit toolchain (`moonc >= 1.0.0-rc3`). Add `Hhsqoo/avro_ipc` from [mooncakes.io](https://mooncakes.io/docs/Hhsqoo/avro_ipc):

```bash
moon add Hhsqoo/avro_ipc
```

## Quick Start

### Stateless HTTP & Stateful TCP Socket RPC

```moonbit
let proto = @protocol.parse_protocol(simple_avpr)
let rpc_server = @ipc.RpcServer::new(proto)
rpc_server.register("add", (params, _meta) => {
  match (params.get("arg1"), params.get("arg2")) {
    (Some(@schema.Datum::Int(a)), Some(@schema.Datum::Int(b))) =>
      @ipc.CallOutcome::Success(@schema.Datum::Int(a + b))
    _ => @ipc.CallOutcome::SystemError("invalid arguments")
  }
})

// Optional server-side interceptor (e.g. metadata injection or auth check)
rpc_server.add_interceptor(
  @ipc.ServerInterceptor::new(
    after_call=Some(fn(ctx, _outcome) {
      ctx.response_meta["x-server"] = b"avro-ipc"
    }),
  ),
)

// 1. Stateless HTTP RPC
let http_srv = @avro_http.AvroHttpServer::bind("127.0.0.1:0", rpc_server)
let http_cli = @avro_http.AvroHttpClient::new(
  "http://127.0.0.1:\{http_srv.port()}/",
  proto,
)
let _http_resp = http_cli.call("add", {
  "arg1": @schema.Datum::Int(1),
  "arg2": @schema.Datum::Int(1),
})

// 2. Stateful TCP Socket RPC (single handshake per persistent connection)
let tcp_srv = @avro_socket.AvroSocketServer::bind("127.0.0.1:0", rpc_server)
let tcp_cli = @avro_socket.AvroSocketClient::connect(
  "127.0.0.1:\{tcp_srv.port()}",
  proto,
)
defer tcp_cli.close()
let _tcp_resp = tcp_cli.call("add", {
  "arg1": @schema.Datum::Int(20),
  "arg2": @schema.Datum::Int(22),
})
```

## Building, Testing, and Running Benchmarks

```bash
# Format check
moon fmt --check

# Strict type check with warnings as errors across all targets
moon check --deny-warn --target all

# Run debug & release tests across all supported backends (wasm, wasm-gc, js, native)
moon test --target all
moon test --target all --release

# Run the end-to-end HTTP + Stateful TCP Socket RPC demonstration
moon run demo --target native

# Run micro-benchmarks (codec, schema, framing, ipc) in release mode
moon bench --target native --release

# Run loopback HTTP vs. Stateful TCP Socket transport benchmark
moon run bench --target native --release
```

## Measured Benchmarks

Measured on `Linux 6.12.115+ x86_64` (8 vCPU Intel Xeon) in `--target native --release` mode (CI, `.mbti` generation, and `mooncakes.io` release verification all run on `moonc >= 1.0.0-rc3`):

### Micro-Benchmarks (`moon bench --target native --release`)

| Benchmark | Mean ± σ | Range (min … max) |
| --- | --- | --- |
| `codec`: ZigZag `int`/`long` round-trip (100 pairs) | **2.16 µs** ± 60.46 ns | 2.10 µs … 2.27 µs |
| `codec`: `string`/`bytes` round-trip | **269.98 ns** ± 15.05 ns | 257.31 ns … 306.47 ns |
| `codec`: MD5 (64 B / 4 KB) | **415.61 ns** / **13.48 µs** | 414.43 ns … 417.50 ns / 13.41 µs … 13.63 µs |
| `codec`: CRC-64-AVRO (64 B / 4 KB) | **128.54 ns** / **10.26 µs** | 128.32 ns … 128.74 ns / 10.25 µs … 10.27 µs |
| `codec`: SHA-256 (64 B / 4 KB) | **686.09 ns** / **21.79 µs** | 683.81 ns … 688.23 ns / 21.03 µs … 24.80 µs |
| `schema`: Simple record encode/decode | **706.29 ns** ± 71.23 ns | 655.09 ns … 867.34 ns |
| `schema`: Complex nested record (enum+union+array+map) | **1.77 µs** ± 61.97 ns | 1.71 µs … 1.91 µs |
| `schema`: Schema Resolution (v1 -> v2 evolution) | **510.38 ns** ± 59.97 ns | 451.47 ns … 599.34 ns |
| `schema`: Parsing Canonical Form + CRC-64-AVRO | **2.74 µs** ± 17.68 ns | 2.73 µs … 2.77 µs |
| `schema`: Single-Object Encoding round-trip | **1.82 µs** ± 12.36 ns | 1.81 µs … 1.85 µs |
| `framing`: 1 KB / 64 KB multi-chunk encode/decode | **362.14 ns** / **15.77 µs** | 353.60 ns … 370.76 ns / 15.72 µs … 15.94 µs |
| `ipc`: In-memory stateful established RPC round-trip | **2.24 µs** ± 9.92 ns | 2.23 µs … 2.25 µs |
| `ipc`: In-memory stateless `NONE` handshake + retry | **27.06 µs** ± 172.68 ns | 26.89 µs … 27.48 µs |
| `ipc`: In-memory stateful typed `AppError` round-trip | **2.56 µs** ± 61.38 ns | 2.52 µs … 2.70 µs |

### Loopback Transport Benchmark (`moon run bench --target native --release`)

| Transport (127.0.0.1 loopback) | Calls | Elapsed | Avg Latency | Throughput |
| --- | --- | --- | --- | --- |
| Stateless HTTP (`AvroHttpClient` -> `AvroHttpServer`) | 200 | 22 ms | **110 µs / call** | **~9,091 calls/sec** |
| Stateful TCP Socket (`AvroSocketClient` -> `AvroSocketServer`) | 1,000 | 16 ms | **16 µs / call** | **~62,500 calls/sec** |

## Conformance & Interoperability

- All core packages pass `moon test --target all` and `moon test --target all --release` across `wasm`, `wasm-gc`, `js`, and `native` (**91** cross-target tests; **103** tests on `native` including HTTP and TCP Socket integration/concurrency/adversarial tests, plus **18** benchmarks).
- Includes an Object Container File (OCF) test reader verifying the official Apache Avro RPC interoperability vectors (`simple.avpr` with `hello/world`, `echo/foo`, and `add/onePlusOne` request/response `.avro` fixtures) without altering expectations.
- CRC-64-AVRO verified against official Apache Avro `SchemaNormalization` vectors; SHA-256 verified against NIST FIPS 180-4 vectors; MD5 verified against RFC 1321 vectors.
- Verified bi-directionally over HTTP against Apache Avro's official Python `avro.tool` (`rpcreceive` and `rpcsend`) including multi-buffer framing and `NONE` -> protocol-resend handshake negotiation.

## Upstream Reference, Attribution & License

Implemented against the [Apache Avro 1.12.0 Specification](https://avro.apache.org/docs/1.12.0/specification/).

This repository includes and adapts official test schemas and RPC interoperability fixtures from [Apache Avro](https://github.com/apache/avro) (`share/test/schemas/simple.avpr` and `share/test/interop/rpc/{hello,echo,add}/*/request.avro|response.avro` in `ipc/interop_test.mbt`, `protocol/protocol_test.mbt`, and `demo/main.mbt`):

> Apache Avro  
> Copyright 2010-2025 The Apache Software Foundation  
> This product includes software developed at The Apache Software Foundation (https://www.apache.org/).

See [NOTICE](NOTICE) for the full upstream Apache Avro attribution notice required by Section 4(d) of the Apache License, Version 2.0.

Licensed under the [Apache License, Version 2.0](LICENSE).
