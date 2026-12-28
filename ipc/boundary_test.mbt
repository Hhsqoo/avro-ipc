///|
let boundary_proto_json : String =
  #|{
  #|  "protocol": "BoundarySvc",
  #|  "types": [
  #|    {"type": "error", "name": "MyErr", "fields": [{"name": "reason", "type": "string"}]}
  #|  ],
  #|  "messages": {
  #|    "echo": {"request": [{"name": "s", "type": "string"}], "response": "string", "errors": ["MyErr"]},
  #|    "unhandled": {"request": [], "response": "string"},
  #|    "ping_oneway": {"request": [], "response": "null", "one-way": true}
  #|  }
  #|}

///|
test "ipc rejects invalid hash length in handshake and invalid error flag in call response" {
  let enc = @codec.Encoder::new()
  let mut bad_hash = false
  @ipc.encode_handshake_request_into(enc, {
    client_hash: b"short",
    client_protocol: None,
    server_hash: b"0123456789abcdef",
    meta: None,
  }) catch {
    @ipc.IpcError::InvalidHashLength(5) => bad_hash = true
    _ => ()
  }
  assert_true(bad_hash)

  // Invalid error flag byte (0x02) in call response
  let proto = @protocol.parse_protocol(boundary_proto_json)
  let msg = proto.get_message("echo").unwrap()
  let resp_enc = @codec.Encoder::new()
  @ipc.encode_meta_into(resp_enc, Map([]))
  resp_enc.write_byte(b'\x02')
  let dec = @codec.Decoder::new(resp_enc.to_bytes())
  let mut bad_flag = false
  ignore(
    @ipc.decode_call_response_from(dec, proto, proto, msg, msg) catch {
      @ipc.IpcError::InvalidErrorFlag(b) => {
        bad_flag = b == b'\x02'
        { meta: Map([]), is_error: false, payload: @schema.Datum::Null, }
      }
      _ => { meta: Map([]), is_error: false, payload: @schema.Datum::Null, }
    },
  )
  assert_true(bad_flag)
}

///|
test "ipc CLIENT handshake match updates remote_protocol and rejects missing serverProtocol" {
  let srv_proto = @protocol.parse_protocol(boundary_proto_json)
  let cli_proto = @protocol.parse_protocol(
    (
      #|{"protocol":"BoundarySvc","messages":{"echo":{"request":[{"name":"s","type":"string"}],"response":"string"}}}
    ),
  )
  let server = @ipc.RpcServer::new(srv_proto)
  server.cache_remote_protocol(cli_proto)
  server.register("echo", fn(p, _m) { @ipc.CallOutcome::Success(p["s"]) })
  let srv_sess = server.new_session(stateful=true)
  let cli_sess = @ipc.ClientSession::new(cli_proto, stateful=true)

  // Server knows client (cached), client has wrong server_hash => CLIENT match in 1 roundtrip!
  let resp = cli_sess
    .call_with("echo", { "s": @schema.Datum::String("client-match") }, req => {
      srv_sess.handle_framed(req)
    })
    .unwrap()
  assert_eq(resp.payload, @schema.Datum::String("client-match"))
  assert_eq(server.metrics().handshakes_client, 1L)
  assert_true(cli_sess.remote_protocol() is Some(_))

  // Malformed CLIENT response missing serverProtocol/serverHash must raise HandshakeFailed
  let bad_cli = @ipc.ClientSession::new(cli_proto, stateful=false)
  let enc = @codec.Encoder::new()
  @ipc.encode_handshake_response_into(enc, {
    match_status: @ipc.HandshakeMatch::Client,
    server_protocol: None,
    server_hash: None,
    meta: None,
  })
  let mut hs_err = false
  ignore(
    bad_cli.process_response_frame(
      "echo",
      @framing.encode_frame(enc.to_bytes()),
    ) catch {
      @ipc.IpcError::HandshakeFailed(_) => {
        hs_err = true
        @ipc.ClientStep::RetryWithProtocol
      }
      _ => @ipc.ClientStep::RetryWithProtocol
    },
  )
  assert_true(hs_err)
}

///|
test "ipc unknown message, unhandled message, and out-of-bounds AppError index return SystemError" {
  let proto = @protocol.parse_protocol(boundary_proto_json)
  let server = @ipc.RpcServer::new(proto)
  server.register("echo", fn(_p, _m) {
    // Declared errors has 1 item (index 0); index 9 is out of bounds -> SystemError
    @ipc.CallOutcome::AppError(9, @schema.Datum::Null)
  })
  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)

  let r_oob = cli
    .call_with("echo", { "s": @schema.Datum::String("x") }, req => {
      srv.handle_framed(req)
    })
    .unwrap()
  assert_true(r_oob.is_error)

  let r_unhandled = cli
    .call_with("unhandled", Map([]), req => srv.handle_framed(req))
    .unwrap()
  assert_true(r_unhandled.is_error)
  assert_eq(server.metrics().calls_system_error, 2L)
}

///|
test "ipc chained interceptors execute in order and short-circuit on rejection" {
  let proto = @protocol.parse_protocol(boundary_proto_json)
  let server = @ipc.RpcServer::new(proto)
  let order : Array[String] = []
  server.add_interceptor(
    @ipc.ServerInterceptor::new(
      before_call=Some(fn(ctx) {
        order.push("ic1-before")
        if ctx.request_meta.contains("block") {
          Some("blocked by ic1")
        } else {
          None
        }
      }),
      after_call=Some(fn(_ctx, _o) { order.push("ic1-after") }),
    ),
  )
  server.add_interceptor(
    @ipc.ServerInterceptor::new(
      before_call=Some(fn(_ctx) {
        order.push("ic2-before")
        None
      }),
      after_call=Some(fn(_ctx, _o) { order.push("ic2-after") }),
    ),
  )
  server.register("echo", fn(p, _m) {
    order.push("handler")
    @ipc.CallOutcome::Success(p["s"])
  })

  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)
  ignore(
    cli.call_with("echo", { "s": @schema.Datum::String("ok") }, req => {
      srv.handle_framed(req)
    }),
  )
  assert_eq(order, [
    "ic1-before", "ic2-before", "handler", "ic1-after", "ic2-after",
  ])

  order.clear()
  let blocked = cli
    .call_with(
      "echo",
      { "s": @schema.Datum::String("nope") },
      req => srv.handle_framed(req),
      meta={ "block": b"1" },
    )
    .unwrap()
  assert_true(blocked.is_error)
  assert_eq(order, ["ic1-before"])
}

///|
test "ipc stateful one-way before handshake gets handshake response, after handshake gets None" {
  let proto = @protocol.parse_protocol(boundary_proto_json)
  let server = @ipc.RpcServer::new(proto)
  let mut count = 0
  server.register("ping_oneway", fn(_p, _m) {
    count += 1
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })
  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)
  // First call establishes handshake (receives handshake frame from server)
  let mut responses_seen = 0
  ignore(
    cli.call_with("ping_oneway", Map([]), req => {
      let r = srv.handle_framed(req)
      if r is Some(_) {
        responses_seen += 1
      }
      r
    }),
  )
  assert_eq(responses_seen, 1)
  assert_eq(cli.is_handshake_done(), true)

  // Second one-way call after handshake sends NO response frame
  ignore(
    cli.call_with("ping_oneway", Map([]), req => {
      let r = srv.handle_framed(req)
      if r is Some(_) {
        responses_seen += 1
      }
      r
    }),
  )
  assert_eq(responses_seen, 1)
  assert_eq(count, 2)
}

///|
test "ipc response metadata preserved on AppError and SystemError" {
  let proto = @protocol.parse_protocol(boundary_proto_json)
  let server = @ipc.RpcServer::new(proto)
  server.register_with_meta("echo", fn(p, _m) {
    if p["s"] == @schema.Datum::String("app") {
      (
        @ipc.CallOutcome::AppError(
          0,
          @schema.Datum::Record({ "reason": @schema.Datum::String("bad") }),
        ),
        { "x-err-src": b"app" },
      )
    } else {
      (@ipc.CallOutcome::SystemError("sysfail"), { "x-err-src": b"sys" })
    }
  })
  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)

  let r1 = cli
    .call_with("echo", { "s": @schema.Datum::String("app") }, req => {
      srv.handle_framed(req)
    })
    .unwrap()
  assert_true(r1.is_error)
  assert_eq(r1.meta.get("x-err-src"), Some(b"app"))

  let r2 = cli
    .call_with("echo", { "s": @schema.Datum::String("sys") }, req => {
      srv.handle_framed(req)
    })
    .unwrap()
  assert_true(r2.is_error)
  assert_eq(r2.meta.get("x-err-src"), Some(b"sys"))
}
