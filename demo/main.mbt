// Copyright 2026 Hhsqoo
//
// Contains a demonstration protocol adapted from Apache Avro's
// `share/test/schemas/simple.avpr` (https://github.com/apache/avro):
//
//   Apache Avro
//   Copyright 2010-2025 The Apache Software Foundation
//   This product includes software developed at
//   The Apache Software Foundation (https://www.apache.org/).
//
// Licensed under the Apache License, Version 2.0 (see LICENSE and NOTICE).

///|
let simple_protocol_json : String =
  #|{
  #|  "namespace": "org.apache.avro.test",
  #|  "protocol": "Simple",
  #|  "doc": "Protocol used for Avro IPC demo.",
  #|  "types": [
  #|    {"name": "Kind", "type": "enum", "symbols": ["FOO","BAR","BAZ"]},
  #|    {"name": "MD5", "type": "fixed", "size": 16},
  #|    {"name": "TestRecord", "type": "record",
  #|     "fields": [
  #|       {"name": "name", "type": "string", "order": "ignore"},
  #|       {"name": "kind", "type": "Kind", "order": "descending"},
  #|       {"name": "hash", "type": "MD5"}
  #|     ]},
  #|    {"name": "TestError", "type": "error", "fields": [
  #|       {"name": "message", "type": "string"}
  #|     ]}
  #|  ],
  #|  "messages": {
  #|    "hello": {
  #|      "request": [{"name": "greeting", "type": "string", "aliases": ["salute"]}],
  #|      "response": "string"
  #|    },
  #|    "echo": {
  #|      "request": [{"name": "record", "type": "TestRecord"}],
  #|      "response": "TestRecord"
  #|    },
  #|    "add": {
  #|      "request": [{"name": "arg1", "type": "int"}, {"name": "arg2", "type": "int"}],
  #|      "response": "int"
  #|    },
  #|    "error": {
  #|      "request": [],
  #|      "response": "null",
  #|      "errors": ["TestError"]
  #|    },
  #|    "ack": {
  #|      "request": [],
  #|      "response": "null",
  #|      "one-way": true
  #|    }
  #|  }
  #|}

///|
let evolved_client_protocol_json : String =
  #|{
  #|  "namespace": "org.apache.avro.test",
  #|  "protocol": "Simple",
  #|  "doc": "Evolved client protocol demonstrating Schema Resolution.",
  #|  "types": [],
  #|  "messages": {
  #|    "add": {
  #|      "request": [{"name": "arg1", "type": "int"}, {"name": "arg2", "type": "int"}],
  #|      "response": "long"
  #|    }
  #|  }
  #|}

///|
async fn main {
  let proto = @protocol.parse_protocol(simple_protocol_json)
  let rpc_server = @ipc.RpcServer::new(proto)
  let mut ack_received = 0
  rpc_server.register("hello", (params, _meta) => {
    match params.get("greeting") {
      Some(@schema.Datum::String("Hello World!")) =>
        @ipc.CallOutcome::Success(@schema.Datum::String("Hello World"))
      Some(@schema.Datum::String(g)) =>
        @ipc.CallOutcome::Success(@schema.Datum::String("Echo: \{g}"))
      _ => @ipc.CallOutcome::SystemError("missing greeting")
    }
  })
  rpc_server.register("echo", (params, _meta) => {
    match params.get("record") {
      Some(r) => @ipc.CallOutcome::Success(r)
      None => @ipc.CallOutcome::SystemError("missing record")
    }
  })
  rpc_server.register("add", (params, _meta) => {
    match (params.get("arg1"), params.get("arg2")) {
      (Some(@schema.Datum::Int(a)), Some(@schema.Datum::Int(b))) =>
        @ipc.CallOutcome::Success(@schema.Datum::Int(a + b))
      _ => @ipc.CallOutcome::SystemError("invalid add arguments")
    }
  })
  rpc_server.register("error", (_params, _meta) => {
    @ipc.CallOutcome::AppError(
      0,
      @schema.Datum::Record({
        "message": @schema.Datum::String("simulated TestError over HTTP 200"),
      }),
    )
  })
  rpc_server.register("ack", (_params, _meta) => {
    ack_received += 1
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })

  @async.with_task_group(group => {
    let server = @avro_http.AvroHttpServer::bind(
      "127.0.0.1:0",
      rpc_server,
      chunk_size=13,
    )
    let port = server.port()
    let url = "http://127.0.0.1:\{port}/"
    println("Avro HTTP RPC server listening on \{url}")
    group.spawn_bg(no_wait=true, () => {
      defer server.close()
      server.serve_forever()
    })

    let client = @avro_http.AvroHttpClient::new(url, proto, chunk_size=7)
    client.ping()
    println("[ping] OK (handshake complete)")

    let hello_resp = client
      .call("hello", { "greeting": @schema.Datum::String("Hello World!") })
      .unwrap()
    println(
      "[hello] is_error=\{hello_resp.is_error} payload=\{@debug.to_string(hello_resp.payload)}",
    )

    let echo_rec : @schema.Datum = @schema.Datum::Record({
      "name": @schema.Datum::String("Foo"),
      "kind": @schema.Datum::Enum("FOO"),
      "hash": @schema.Datum::Fixed(b"0123456789012345"),
    })
    let echo_resp = client.call("echo", { "record": echo_rec }).unwrap()
    println("[echo] match=\{echo_resp.payload == echo_rec}")

    let add_resp = client
      .call("add", {
        "arg1": @schema.Datum::Int(1),
        "arg2": @schema.Datum::Int(1),
      })
      .unwrap()
    println("[add] 1 + 1 => \{@debug.to_string(add_resp.payload)}")

    ignore(client.call("ack", Map([])))
    println("[ack] one-way delivered (server ack_received=\{ack_received})")

    let err_resp = client.call("error", Map([])).unwrap()
    println(
      "[error] HTTP 200 carrying Avro error: is_error=\{err_resp.is_error} payload=\{@debug.to_string(err_resp.payload)}",
    )

    // Schema evolution demo: server returns int, evolved client reads long via NONE->resend handshake
    let evolved_proto = @protocol.parse_protocol(evolved_client_protocol_json)
    let evolved_client = @avro_http.AvroHttpClient::new(
      url,
      evolved_proto,
      chunk_size=5,
    )
    let evolved_resp = evolved_client
      .call("add", {
        "arg1": @schema.Datum::Int(20),
        "arg2": @schema.Datum::Int(22),
      })
      .unwrap()
    println(
      "[schema-evolution] int->long 20 + 22 => \{@debug.to_string(evolved_resp.payload)}",
    )

    // Stateful TCP Socket RPC + Metadata Interceptor demo
    rpc_server.add_interceptor(
      @ipc.ServerInterceptor::new(
        after_call=Some(fn(ctx, _outcome) {
          ctx.response_meta["x-transport"] = b"avro-tcp"
        }),
      ),
    )
    let tcp_server = @avro_socket.AvroSocketServer::bind(
      "127.0.0.1:0",
      rpc_server,
      chunk_size=13,
    )
    let tcp_addr = "127.0.0.1:\{tcp_server.port()}"
    println("Avro Stateful TCP Socket RPC server listening on \{tcp_addr}")
    group.spawn_bg(no_wait=true, () => {
      defer tcp_server.close()
      tcp_server.serve_forever()
    })

    let tcp_client = @avro_socket.AvroSocketClient::connect(
      tcp_addr,
      proto,
      chunk_size=9,
    )
    defer tcp_client.close()
    tcp_client.ping()
    let tcp_hello = tcp_client
      .call("hello", { "greeting": @schema.Datum::String("TCP World!") })
      .unwrap()
    ignore(tcp_client.call("ack", Map([])))
    let tcp_add = tcp_client
      .call("add", {
        "arg1": @schema.Datum::Int(30),
        "arg2": @schema.Datum::Int(12),
      })
      .unwrap()
    println(
      "[tcp] hello=\{@debug.to_string(tcp_hello.payload)} add=\{@debug.to_string(tcp_add.payload)} meta_transport=\{tcp_add.meta.contains("x-transport")}",
    )
    let stats = rpc_server.metrics()
    println(
      "[metrics] total=\{stats.calls_total} ok=\{stats.calls_succeeded} app_err=\{stats.calls_app_error} one_way=\{stats.one_way_calls}",
    )
  })
}
