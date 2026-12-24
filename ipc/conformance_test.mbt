///|
test "NONE handshake does not invoke handler until retry succeeds" {
  let srv_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Counter",
      #|  "messages": {
      #|    "inc": {"request": [{"name": "n", "type": "int"}], "response": "int"}
      #|  }
      #|}
    ),
  )
  let cli_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Counter",
      #|  "doc": "Different doc so MD5 differs",
      #|  "messages": {
      #|    "inc": {"request": [{"name": "n", "type": "int"}], "response": "int"}
      #|  }
      #|}
    ),
  )
  let server = @ipc.RpcServer::new(srv_proto)
  let mut calls = 0
  server.register("inc", (params, _meta) => {
    calls += 1
    match params.get("n") {
      Some(@schema.Datum::Int(v)) =>
        @ipc.CallOutcome::Success(@schema.Datum::Int(v + 1))
      _ => @ipc.CallOutcome::SystemError("bad arg")
    }
  })
  let srv = server.new_session(stateful=false)
  let cli = @ipc.ClientSession::new(cli_proto, stateful=false)
  let mut wire_trips = 0
  let r = cli.call_with("inc", { "n": @schema.Datum::Int(41) }, req => {
    wire_trips += 1
    srv.handle_framed(req)
  })
  assert_eq(wire_trips, 2)
  assert_eq(calls, 1)
  assert_eq(r.unwrap().payload, @schema.Datum::Int(42))
}

///|
test "declared business error vs system error and unknown message" {
  let proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Errors",
      #|  "types": [
      #|    {"name": "NotFound", "type": "error", "fields": [{"name": "key", "type": "string"}]}
      #|  ],
      #|  "messages": {
      #|    "fetch": {
      #|      "request": [{"name": "key", "type": "string"}],
      #|      "response": "string",
      #|      "errors": ["NotFound"]
      #|    },
      #|    "onlyOnClient": {
      #|      "request": [],
      #|      "response": "string"
      #|    }
      #|  }
      #|}
    ),
  )
  let server_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Errors",
      #|  "types": [
      #|    {"name": "NotFound", "type": "error", "fields": [{"name": "key", "type": "string"}]}
      #|  ],
      #|  "messages": {
      #|    "fetch": {
      #|      "request": [{"name": "key", "type": "string"}],
      #|      "response": "string",
      #|      "errors": ["NotFound"]
      #|    }
      #|  }
      #|}
    ),
  )
  let server = @ipc.RpcServer::new(server_proto)
  server.register("fetch", (params, _meta) => {
    match params.get("key") {
      Some(@schema.Datum::String("missing")) =>
        @ipc.CallOutcome::AppError(
          0,
          @schema.Datum::Record({ "key": @schema.Datum::String("missing") }),
        )
      Some(@schema.Datum::String("crash")) =>
        @ipc.CallOutcome::SystemError("internal failure")
      _ => @ipc.CallOutcome::Success(@schema.Datum::String("found"))
    }
  })

  let srv = server.new_session(stateful=false)
  let cli = @ipc.ClientSession::new(proto, stateful=false)

  // Declared error -> union index 1
  let r_app = cli
    .call_with("fetch", { "key": @schema.Datum::String("missing") }, req => {
      srv.handle_framed(req)
    })
    .unwrap()
  assert_eq(r_app.is_error, true)
  assert_eq(
    r_app.payload,
    @schema.Datum::Union(
      1,
      @schema.Datum::Record({ "key": @schema.Datum::String("missing") }),
    ),
  )

  // System error -> union index 0 ("string")
  let r_sys = cli
    .call_with("fetch", { "key": @schema.Datum::String("crash") }, req => {
      srv.handle_framed(req)
    })
    .unwrap()
  assert_eq(r_sys.is_error, true)
  assert_eq(
    r_sys.payload,
    @schema.Datum::Union(0, @schema.Datum::String("internal failure")),
  )

  // Unknown message on server -> system error at union index 0
  let r_unk = cli
    .call_with("onlyOnClient", Map([]), req => srv.handle_framed(req))
    .unwrap()
  assert_eq(r_unk.is_error, true)
  match r_unk.payload {
    @schema.Datum::Union(0, @schema.Datum::String(msg)) =>
      assert_true(msg.contains("unknown message"))
    _ => fail("expected system error union index 0 for unknown message")
  }
}

///|
test "request parameter schema resolution with aliases, promotion, and defaults" {
  let client_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Greet",
      #|  "messages": {
      #|    "hello": {
      #|      "request": [
      #|        {"name": "salute", "type": "string"},
      #|        {"name": "times", "type": "int"}
      #|      ],
      #|      "response": "string"
      #|    }
      #|  }
      #|}
    ),
  )
  let server_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Greet",
      #|  "messages": {
      #|    "hello": {
      #|      "request": [
      #|        {"name": "greeting", "type": "string", "aliases": ["salute"]},
      #|        {"name": "times", "type": "long"},
      #|        {"name": "suffix", "type": "string", "default": "!"}
      #|      ],
      #|      "response": "string"
      #|    }
      #|  }
      #|}
    ),
  )
  let server = @ipc.RpcServer::new(server_proto)
  server.register("hello", (params, _meta) => {
    let g = match params.get("greeting") {
      Some(@schema.Datum::String(s)) => s
      _ => ""
    }
    let t = match params.get("times") {
      Some(@schema.Datum::Long(v)) => v
      _ => 0L
    }
    let suf = match params.get("suffix") {
      Some(@schema.Datum::String(s)) => s
      _ => ""
    }
    @ipc.CallOutcome::Success(@schema.Datum::String("\{g}x\{t}\{suf}"))
  })
  let srv = server.new_session(stateful=false)
  let cli = @ipc.ClientSession::new(client_proto, stateful=false)
  let resp = cli
    .call_with(
      "hello",
      { "salute": @schema.Datum::String("hi"), "times": @schema.Datum::Int(3) },
      req => srv.handle_framed(req),
    )
    .unwrap()
  assert_eq(resp.payload, @schema.Datum::String("hix3!"))
}

///|
test "stateless ping ignores trailing parameters and negative framing/hash checks" {
  let proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Pingable",
      #|  "messages": {}
      #|}
    ),
  )
  let server = @ipc.RpcServer::new(proto)
  let srv = server.new_session(stateful=false)
  let cli = @ipc.ClientSession::new(proto, stateful=false)
  cli.ping_with(req => srv.handle_framed(req))

  // Corrupted frame missing terminator must fail cleanly
  assert_true(
    (Ok(srv.handle_framed(b"\x00\x00\x00\x02ab")) catch { e => Err(e) })
    is Err(@ipc.FramingFailure(@framing.MissingTerminator)),
  )

  // Invalid MD5 hash length in HandshakeRequest must fail
  let enc = @codec.Encoder::new()
  assert_true(
    (Ok(
      @ipc.encode_handshake_request_into(enc, {
        client_hash: b"short",
        client_protocol: None,
        server_hash: proto.md5,
        meta: None,
      }),
    ) catch {
      e => Err(e)
    })
    is Err(@ipc.InvalidHashLength(5)),
  )
}

///|
test "bounded NONE handshake retry prevents infinite loop and validates malformed CLIENT response" {
  let proto = @protocol.parse_protocol(
    (
      #|{"protocol": "Guard", "messages": {"ping": {"request": [], "response": "string"}}}
    ),
  )
  // Malicious/broken server that always replies NONE
  let none_enc = @codec.Encoder::new()
  @ipc.encode_handshake_response_into(none_enc, {
    match_status: @ipc.HandshakeMatch::NoMatch,
    server_protocol: None,
    server_hash: None,
    meta: None,
  })
  let always_none_frame = @framing.encode_frame(none_enc.to_bytes())
  let cli = @ipc.ClientSession::new(proto, stateful=false)
  let mut attempts = 0
  let res = Ok(
    cli.call_with("ping", Map([]), _req => {
      attempts += 1
      Some(always_none_frame)
    }),
  ) catch {
    e => Err(e)
  }
  assert_eq(attempts, 2)
  assert_true(res is Err(@ipc.HandshakeFailed(_)))

  // Malformed CLIENT response missing serverProtocol must be rejected
  let bad_client_enc = @codec.Encoder::new()
  @ipc.encode_handshake_response_into(bad_client_enc, {
    match_status: @ipc.HandshakeMatch::Client,
    server_protocol: None,
    server_hash: Some(proto.md5),
    meta: None,
  })
  let bad_frame = @framing.encode_frame(bad_client_enc.to_bytes())
  let cli2 = @ipc.ClientSession::new(proto, stateful=false)
  assert_true(
    (Ok(cli2.process_response_frame("ping", bad_frame)) catch { e => Err(e) })
    is Err(@ipc.HandshakeFailed(_)),
  )

  // Invalid server_hash length in HandshakeResponse encoding rejected
  let bad_hash_enc = @codec.Encoder::new()
  assert_true(
    (Ok(
      @ipc.encode_handshake_response_into(bad_hash_enc, {
        match_status: @ipc.HandshakeMatch::Client,
        server_protocol: Some(proto.to_json_string()),
        server_hash: Some(b"12345"),
        meta: None,
      }),
    ) catch {
      e => Err(e)
    })
    is Err(@ipc.InvalidHashLength(5)),
  )
}

///|
test "request and response metadata passthrough in stateless and stateful sessions" {
  let proto = @protocol.parse_protocol(
    (
      #|{"protocol": "MetaSvc", "messages": {"echo": {"request": [{"name": "x", "type": "string"}], "response": "string"}}}
    ),
  )
  let server = @ipc.RpcServer::new(proto)
  server.register_with_meta("echo", (params, req_meta) => {
    let trace = req_meta.get("trace-id").unwrap_or(b"none")
    (
      @ipc.CallOutcome::Success(params.get("x").unwrap()),
      { "echo-trace": trace, "srv": b"ok" },
    )
  })
  for stateful in [false, true] {
    let srv = server.new_session(stateful~)
    let cli = @ipc.ClientSession::new(proto, stateful~)
    for seq in [b"t1", b"t2"] {
      let resp = cli
        .call_with(
          "echo",
          { "x": @schema.Datum::String("hi") },
          req => srv.handle_framed(req),
          meta={ "trace-id": seq },
        )
        .unwrap()
      assert_eq(resp.is_error, false)
      assert_eq(resp.payload, @schema.Datum::String("hi"))
      assert_eq(resp.meta.get("echo-trace"), Some(seq))
      assert_eq(resp.meta.get("srv"), Some(b"ok"))
    }
  }
}

///|
test "out-of-bounds error union index in call response is rejected" {
  let proto = @protocol.parse_protocol(
    (
      #|{"protocol": "ErrIdx", "messages": {"op": {"request": [], "response": "null"}}}
    ),
  )
  let msg = proto.get_message("op").unwrap()
  let bad = @codec.Encoder::new()
  @ipc.encode_meta_into(bad, Map([]))
  bad.write_bool(true)
  bad.write_long(3L) // effective_errors only has index 0 ("string")
  let dec = @codec.Decoder::new(bad.to_bytes())
  assert_true(
    (Ok(@ipc.decode_call_response_from(dec, proto, proto, msg, msg)) catch {
      e => Err(e)
    })
    is Err(@ipc.SchemaFailure(@schema.DecodeError(_))),
  )
}
