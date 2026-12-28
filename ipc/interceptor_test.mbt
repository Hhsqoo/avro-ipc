///|
let interceptor_proto_json : String =
  #|{
  #|  "protocol": "SecureEcho",
  #|  "namespace": "org.example",
  #|  "messages": {
  #|    "echo": {
  #|      "request": [{"name": "msg", "type": "string"}],
  #|      "response": "string"
  #|    },
  #|    "notify": {
  #|      "request": [{"name": "msg", "type": "string"}],
  #|      "response": "null",
  #|      "one-way": true
  #|    }
  #|  }
  #|}

///|
test "server and client interceptors propagate metadata and enforce auth" {
  let proto = @protocol.parse_protocol(interceptor_proto_json)
  let server = @ipc.RpcServer::new(proto)
  let errors_seen : Array[String] = []
  server.add_interceptor(
    @ipc.ServerInterceptor::new(
      before_call=Some(fn(ctx) {
        match ctx.request_meta.get("x-auth") {
          Some(tok) =>
            if tok == b"secret-token" {
              ctx.response_meta["x-trace"] = b"trace-ok"
              None
            } else {
              Some("unauthorized token")
            }
          None => Some("missing x-auth metadata")
        }
      }),
      after_call=Some(fn(ctx, _outcome) {
        ctx.response_meta["x-server"] = b"avro-ipc"
      }),
      on_error=Some(fn(_ctx, msg) { errors_seen.push(msg) }),
    ),
  )
  server.register("echo", fn(params, _meta) {
    @ipc.CallOutcome::Success(params["msg"])
  })

  let srv_session = server.new_session(stateful=true)

  // Unauthenticated client is rejected by before_call interceptor
  let unauth_client = @ipc.ClientSession::new(proto, stateful=true)
  let reject_resp = unauth_client
    .call_with("echo", { "msg": @schema.Datum::String("hi") }, req => {
      srv_session.handle_framed(req)
    })
    .unwrap()
  assert_true(reject_resp.is_error)
  assert_eq(errors_seen.length(), 1)
  assert_eq(errors_seen[0], "missing x-auth metadata")

  // Authenticated client with client-side interceptor succeeds and receives response metadata
  let srv_session2 = server.new_session(stateful=true)
  let auth_client = @ipc.ClientSession::new(proto, stateful=true)
  let observed_traces : Array[Bytes] = []
  auth_client.add_interceptor(
    @ipc.ClientInterceptor::new(
      before_send=Some(fn(_msg, meta) { meta["x-auth"] = b"secret-token" }),
      after_receive=Some(fn(_msg, resp_opt) {
        match resp_opt {
          Some(r) =>
            match r.meta.get("x-trace") {
              Some(t) => observed_traces.push(t)
              None => ()
            }
          None => ()
        }
      }),
    ),
  )
  let ok_resp = auth_client
    .call_with("echo", { "msg": @schema.Datum::String("hello") }, req => {
      srv_session2.handle_framed(req)
    })
    .unwrap()
  assert_eq(ok_resp.is_error, false)
  assert_eq(ok_resp.payload, @schema.Datum::String("hello"))
  assert_eq(ok_resp.meta.get("x-trace"), Some(b"trace-ok"))
  assert_eq(ok_resp.meta.get("x-server"), Some(b"avro-ipc"))
  assert_eq(observed_traces.length(), 1)
  assert_eq(observed_traces[0], b"trace-ok")

  // Verify metrics snapshot
  let sm = server.metrics()
  assert_eq(sm.calls_total, 2L)
  assert_eq(sm.calls_succeeded, 1L)
  assert_eq(sm.calls_system_error, 1L)
  let cm = auth_client.metrics()
  assert_eq(cm.calls_total, 1L)
  assert_eq(cm.calls_succeeded, 1L)
}

///|
test "client handshake NONE retry guard stops infinite retry loops" {
  let proto = @protocol.parse_protocol(interceptor_proto_json)
  let client = @ipc.ClientSession::new(proto, max_handshake_retries=2)
  // Build a valid NONE handshake response frame
  let enc = @codec.Encoder::new()
  @ipc.encode_handshake_response_into(enc, {
    match_status: @ipc.HandshakeMatch::NoMatch,
    server_protocol: None,
    server_hash: None,
    meta: None,
  })
  let none_frame = @framing.encode_frame(enc.to_bytes())
  let mut transport_calls = 0
  let mut failed = false
  ignore(
    client.call_with("echo", { "msg": @schema.Datum::String("loop") }, fn(
      _req,
    ) {
      transport_calls += 1
      Some(none_frame)
    }) catch {
      @ipc.IpcError::HandshakeFailed(_) => {
        failed = true
        None
      }
      _ => None
    },
  )
  assert_true(failed)
  // Initial call + 2 retries = 3 transport calls total
  assert_eq(transport_calls, 3)
  assert_eq(client.metrics().handshakes_none, 3L)
}

///|
test "server session enforces configured FrameLimits" {
  let proto = @protocol.parse_protocol(interceptor_proto_json)
  let tight : @framing.FrameLimits = {
    max_frame_bytes: 16,
    max_chunk_bytes: 16,
    max_chunks: 4,
  }
  let server = @ipc.RpcServer::new(proto, frame_limits=tight)
  let session = server.new_session()
  let oversized = @framing.encode_frame(b"012345678901234567890123456789")
  let mut rejected = false
  ignore(
    session.handle_framed(oversized) catch {
      @ipc.IpcError::FramingFailure(
        @framing.FramingError::FrameLimitExceeded(_),
      ) => {
        rejected = true
        None
      }
      _ => None
    },
  )
  assert_true(rejected)
}
