///|
let tcp_simple_proto : String =
  #|{
  #|  "protocol": "SimpleTcp",
  #|  "namespace": "org.example.tcp",
  #|  "types": [
  #|    {"type": "error", "name": "TestError", "fields": [{"name": "message", "type": "string"}]}
  #|  ],
  #|  "messages": {
  #|    "hello": {
  #|      "request": [{"name": "greeting", "type": "string"}],
  #|      "response": "string"
  #|    },
  #|    "add": {
  #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
  #|      "response": "int"
  #|    },
  #|    "ack": {
  #|      "request": [],
  #|      "response": "null",
  #|      "one-way": true
  #|    },
  #|    "fail": {
  #|      "request": [],
  #|      "response": "null",
  #|      "errors": ["TestError"]
  #|    }
  #|  }
  #|}

///|
let tcp_evolved_client_proto : String =
  #|{
  #|  "protocol": "SimpleTcp",
  #|  "namespace": "org.example.tcp",
  #|  "messages": {
  #|    "add": {
  #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
  #|      "response": "long"
  #|    }
  #|  }
  #|}

///|
async test "stateful TCP socket RPC: single handshake, multi-call, one-way, typed error" {
  let proto = @protocol.parse_protocol(tcp_simple_proto)
  let rpc = @ipc.RpcServer::new(proto)
  let mut ack_count = 0
  rpc.register("hello", fn(params, _meta) {
    match params["greeting"] {
      @schema.Datum::String(s) =>
        @ipc.CallOutcome::Success(@schema.Datum::String("hi:" + s))
      _ => @ipc.CallOutcome::SystemError("bad greeting")
    }
  })
  rpc.register("add", fn(params, _meta) {
    match (params["a"], params["b"]) {
      (@schema.Datum::Int(a), @schema.Datum::Int(b)) =>
        @ipc.CallOutcome::Success(@schema.Datum::Int(a + b))
      _ => @ipc.CallOutcome::SystemError("bad args")
    }
  })
  rpc.register("ack", fn(_params, _meta) {
    ack_count += 1
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })
  rpc.register("fail", fn(_params, _meta) {
    @ipc.CallOutcome::AppError(
      0,
      @schema.Datum::Record({ "message": @schema.Datum::String("boom") }),
    )
  })

  @async.with_task_group(group => {
    let server = @socket.AvroSocketServer::bind(
      "127.0.0.1:0",
      rpc,
      chunk_size=11,
    )
    let addr = "127.0.0.1:\{server.port()}"
    group.spawn_bg(no_wait=true, () => {
      defer server.close()
      server.serve_forever()
    })

    let client = @socket.AvroSocketClient::connect(addr, proto, chunk_size=7)
    defer client.close()

    assert_eq(client.is_handshake_done(), false)
    client.ping()
    assert_eq(client.is_handshake_done(), true)
    assert_eq(rpc.metrics().handshakes_both, 1L)

    // Subsequent calls over the same TCP connection MUST NOT repeat handshake
    let r1 = client
      .call("hello", { "greeting": @schema.Datum::String("tcp") })
      .unwrap()
    assert_eq(r1.is_error, false)
    assert_eq(r1.payload, @schema.Datum::String("hi:tcp"))

    // Stateful one-way call sends no response frame, followed immediately by a normal RPC
    let ack_resp = client.call("ack", Map([]))
    assert_eq(ack_resp, None)

    let r2 = client
      .call("add", { "a": @schema.Datum::Int(19), "b": @schema.Datum::Int(23) })
      .unwrap()
    assert_eq(r2.is_error, false)
    assert_eq(r2.payload, @schema.Datum::Int(42))
    assert_eq(ack_count, 1)

    // Typed application error
    let err_r = client.call("fail", Map([])).unwrap()
    assert_true(err_r.is_error)

    // Handshake only happened ONCE for the entire connection
    assert_eq(rpc.metrics().handshakes_both, 1L)
    assert_eq(rpc.metrics().handshakes_none, 0L)
  })
}

///|
async test "stateful TCP socket RPC: schema evolution via NONE->resend and concurrent clients" {
  let server_proto = @protocol.parse_protocol(tcp_simple_proto)
  let evolved_proto = @protocol.parse_protocol(tcp_evolved_client_proto)
  let rpc = @ipc.RpcServer::new(server_proto)
  rpc.register("add", fn(params, _meta) {
    match (params["a"], params["b"]) {
      (@schema.Datum::Int(a), @schema.Datum::Int(b)) =>
        @ipc.CallOutcome::Success(@schema.Datum::Int(a + b))
      _ => @ipc.CallOutcome::SystemError("bad args")
    }
  })

  @async.with_task_group(group => {
    let server = @socket.AvroSocketServer::bind("127.0.0.1:0", rpc)
    let addr = "127.0.0.1:\{server.port()}"
    group.spawn_bg(no_wait=true, () => {
      defer server.close()
      server.serve_forever()
    })

    // Evolved client triggers NONE -> CLIENT/BOTH resend and resolves int -> long
    let evo = @socket.AvroSocketClient::connect(addr, evolved_proto)
    defer evo.close()
    let r = evo
      .call("add", {
        "a": @schema.Datum::Int(100),
        "b": @schema.Datum::Int(234),
      })
      .unwrap()
    assert_eq(r.payload, @schema.Datum::Long(334L))

    // 4 concurrent TCP clients calling in parallel
    let results : FixedArray[Int32] = FixedArray::make(4, 0)
    @async.with_task_group(cg => {
      for i in 0..<4 {
        let idx = i
        cg.spawn_bg(() => {
          let c = @socket.AvroSocketClient::connect(addr, server_proto)
          defer c.close()
          let resp = c
            .call("add", {
              "a": @schema.Datum::Int(idx * 10),
              "b": @schema.Datum::Int(5),
            })
            .unwrap()
          match resp.payload {
            @schema.Datum::Int(v) => results[idx] = v
            _ => ()
          }
        })
      }
    })
    assert_eq(results[0], 5)
    assert_eq(results[1], 15)
    assert_eq(results[2], 25)
    assert_eq(results[3], 35)
  })
}
