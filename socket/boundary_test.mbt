///|
let sock_bound_proto : String =
  #|{
  #|  "protocol": "SockBound",
  #|  "messages": {
  #|    "echo_bytes": {"request": [{"name": "b", "type": "bytes"}], "response": "bytes"},
  #|    "notify": {"request": [{"name": "n", "type": "int"}], "response": "null", "one-way": true}
  #|  }
  #|}

///|
async test "tcp socket multiple consecutive one-way calls stay stream-aligned + 64KB chunked payload" {
  let proto = @protocol.parse_protocol(sock_bound_proto)
  let rpc = @ipc.RpcServer::new(proto)
  let mut notify_sum = 0
  rpc.register("notify", fn(p, _m) {
    match p["n"] {
      @schema.Datum::Int(v) => notify_sum += v
      _ => ()
    }
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })
  rpc.register("echo_bytes", fn(p, _m) { @ipc.CallOutcome::Success(p["b"]) })

  @async.with_task_group(group => {
    let srv = @socket.AvroSocketServer::bind(
      "127.0.0.1:0",
      rpc,
      chunk_size=1024,
    )
    let addr = "127.0.0.1:\{srv.port()}"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    let cli = @socket.AvroSocketClient::connect(addr, proto, chunk_size=1024)
    defer cli.close()
    cli.ping()
    // Fire 5 consecutive stateful one-way calls with no responses
    for i in 1..<=5 {
      assert_eq(cli.call("notify", { "n": @schema.Datum::Int(i) }), None)
    }
    // Immediately send a 64KB multi-chunk RPC on the same TCP stream
    let big = Bytes::make(65536, b'\xAB')
    let resp = cli
      .call("echo_bytes", { "b": @schema.Datum::Bytes(big) })
      .unwrap()
    assert_eq(resp.is_error, false)
    assert_eq(resp.payload, @schema.Datum::Bytes(big))
    assert_eq(notify_sum, 15)
  })
}

///|
async test "tcp socket server survives abrupt disconnect and malicious oversized frame header" {
  let proto = @protocol.parse_protocol(sock_bound_proto)
  let rpc = @ipc.RpcServer::new(proto)
  rpc.register("echo_bytes", fn(p, _m) { @ipc.CallOutcome::Success(p["b"]) })
  let limits : @framing.FrameLimits = {
    max_frame_bytes: 4096,
    max_chunk_bytes: 1024,
    max_chunks: 16,
  }

  @async.with_task_group(group => {
    let srv = @socket.AvroSocketServer::bind("127.0.0.1:0", rpc, limits~)
    let addr = "127.0.0.1:\{srv.port()}"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    // 1. Rogue raw TCP client sends truncated header and disconnects abruptly
    let parsed = @async_socket.Addr::parse(addr)
    let rogue1 = @async_socket.Tcp::connect(parsed)
    rogue1.write(b"\x00\x00")
    rogue1.close()

    // 2. Rogue raw TCP client sends malicious 2GB chunk length header
    let rogue2 = @async_socket.Tcp::connect(parsed)
    rogue2.write(b"\x7F\xFF\xFF\xFF")
    rogue2.close()

    // 3. Legitimate client still connects and succeeds cleanly!
    let good = @socket.AvroSocketClient::connect(addr, proto, limits~)
    defer good.close()
    let r = good
      .call("echo_bytes", { "b": @schema.Datum::Bytes(b"still-alive") })
      .unwrap()
    assert_eq(r.payload, @schema.Datum::Bytes(b"still-alive"))
  })
}

///|
async test "tcp socket client and server interceptors propagate metadata end-to-end" {
  let proto = @protocol.parse_protocol(sock_bound_proto)
  let rpc = @ipc.RpcServer::new(proto)
  rpc.add_interceptor(
    @ipc.ServerInterceptor::new(
      before_call=Some(fn(ctx) {
        if ctx.request_meta.get("x-key") == Some(b"valid") {
          ctx.response_meta["x-ack"] = b"yes"
          None
        } else {
          Some("denied")
        }
      }),
    ),
  )
  rpc.register("echo_bytes", fn(p, _m) { @ipc.CallOutcome::Success(p["b"]) })

  @async.with_task_group(group => {
    let srv = @socket.AvroSocketServer::bind("127.0.0.1:0", rpc)
    let addr = "127.0.0.1:\{srv.port()}"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    let cli = @socket.AvroSocketClient::connect(addr, proto)
    defer cli.close()
    cli.add_interceptor(
      @ipc.ClientInterceptor::new(
        before_send=Some(fn(_m, meta) { meta["x-key"] = b"valid" }),
      ),
    )
    let r = cli
      .call("echo_bytes", { "b": @schema.Datum::Bytes(b"ok") })
      .unwrap()
    assert_eq(r.is_error, false)
    assert_eq(r.meta.get("x-ack"), Some(b"yes"))
  })
}
