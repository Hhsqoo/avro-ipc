# avro-ipc

Apache Avro 1.12.0 RPC (IPC) protocol library written in MoonBit (`Hhsqoo/avro_ipc`).

## Overview

`avro-ipc` implements the Apache Avro 1.12.0 IPC specification in pure MoonBit, with an optional native HTTP transport built on `moonbitlang/async`:

- **Binary Datum Codec & MD5 (`codec`)**: ZigZag varint `int`/`long`, IEEE 754 little-endian `float`/`double`, length-prefixed `bytes`, UTF-8 validated `string`, `fixed`, `boolean`, `null`, and RFC 1321 MD5 hashing.
- **Schema & Datum Layer (`schema`)**: Full Avro schema parser (`record`, `error`, `enum`, `array`, `map`, `union`, `fixed`, recursive named types, namespace inheritance, aliases, defaults), binary datum encoding/decoding (including negative block counts with byte-size prefixes for arrays and maps), and complete Reader/Writer **Schema Resolution** (primitive promotions, record field reordering/aliases/defaults, enum defaults, union matching).
- **Protocol Declarations (`protocol`)**: `.avpr` parser and validator (including `one-way` constraints), effective error union construction (index `0` reserved for `"string"` system errors), canonical JSON rendering, 16-byte MD5 protocol hashing, and `ProtocolCache`.
- **Message Framing (`framing`)**: 4-byte big-endian multi-buffer framing terminated by a zero-length buffer, with configurable multi-chunk encoding and strict validation against truncation, negative lengths, and missing terminators.
- **IPC Session Engine (`ipc`)**: I/O-agnostic `RpcServer`, `ServerSession`, and `ClientSession` implementing `HandshakeRequest`/`HandshakeResponse` (`BOTH`, `CLIENT`, `NONE` with automatic `clientProtocol` retry and `serverProtocol` response resolution), stateless and stateful transports, empty-name `""` ping, `one-way` semantics (suppressing responses on established stateful connections), and request/response Schema Resolution.
- **HTTP Transport (`http`, native target)**: `AvroHttpServer` and `AvroHttpClient` using `POST` with `Content-Type: avro/binary`, returning HTTP `200 OK` for both normal and Avro error responses per specification.

## Scope & Non-Goals

This library focuses strictly on the Avro 1.12.0 RPC (IPC) protocol and HTTP transport. The following are intentionally out of scope:

- Schema Registry integration
- Static code generation from `.avpr`/`.avsc` files
- Apache Kafka integration

## Package Layout

| Package | Targets | Responsibility |
| --- | --- | --- |
| `Hhsqoo/avro_ipc` | all | Top-level convenience facade |
| `Hhsqoo/avro_ipc/codec` | all | Binary primitives and RFC 1321 MD5 |
| `Hhsqoo/avro_ipc/schema` | all | Schema AST/parser, Datum codec, Schema Resolution |
| `Hhsqoo/avro_ipc/protocol` | all | `.avpr` parser, canonical JSON, MD5 `ProtocolCache` |
| `Hhsqoo/avro_ipc/framing` | all | 4-byte big-endian multi-buffer message framing |
| `Hhsqoo/avro_ipc/ipc` | all | Handshake, call/response wire format, stateless/stateful sessions |
| `Hhsqoo/avro_ipc/http` | native | HTTP `POST` (`avro/binary`) client and server |
| `Hhsqoo/avro_ipc/demo` | native | Runnable end-to-end HTTP RPC server/client demo |

## Quick Start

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

let server = @avro_http.AvroHttpServer::bind("127.0.0.1:0", rpc_server)
let url = "http://127.0.0.1:{server.port()}/"
let client = @avro_http.AvroHttpClient::new(url, proto)
let resp = client.call("add", {
  "arg1": @schema.Datum::Int(1),
  "arg2": @schema.Datum::Int(1),
})
```

## Building, Testing, and Running the Demo

```bash
# Format check
moon fmt --check

# Strict type check with warnings as errors
moon check --deny-warn --target native

# Run tests across all supported backends (wasm, wasm-gc, js, native)
moon test --target all

# Run the end-to-end HTTP RPC demonstration
moon run demo --target native
```

## Conformance & Interoperability

- All core packages pass `moon test --target all` across `wasm`, `wasm-gc`, `js`, and `native`.
- Includes an Object Container File (OCF) test reader verifying the official Apache Avro RPC interoperability vectors (`simple.avpr` with `hello/world`, `echo/foo`, and `add/onePlusOne` request/response `.avro` fixtures) without altering expectations.
- Verified bi-directionally over HTTP against Apache Avro's official Python `avro.tool` (`rpcreceive` and `rpcsend`) including multi-buffer framing and `NONE` -> protocol-resend handshake negotiation.

## Upstream Reference, Attribution & License

Implemented against the [Apache Avro 1.12.0 Specification](https://avro.apache.org/docs/1.12.0/specification/).

This repository includes and adapts official test schemas and RPC interoperability fixtures from [Apache Avro](https://github.com/apache/avro) (`share/test/schemas/simple.avpr` and `share/test/interop/rpc/{hello,echo,add}/*/request.avro|response.avro` in `ipc/interop_test.mbt`, `protocol/protocol_test.mbt`, and `demo/main.mbt`):

> Apache Avro  
> Copyright 2010-2025 The Apache Software Foundation  
> This product includes software developed at The Apache Software Foundation (https://www.apache.org/).

See [NOTICE](NOTICE) for the full upstream Apache Avro attribution notice required by Section 4(d) of the Apache License, Version 2.0.

Licensed under the [Apache License, Version 2.0](LICENSE).
