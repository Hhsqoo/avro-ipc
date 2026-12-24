///|
test "handshake BOTH, NONE auto-resend, and CLIENT serverProtocol resolution" {
  let server_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Echo",
      #|  "namespace": "test.rpc",
      #|  "types": [
      #|    {"name": "Item", "type": "record", "fields": [
      #|      {"name": "id", "type": "int"},
      #|      {"name": "label", "type": "string"},
      #|      {"name": "extra", "type": "string"}
      #|    ]}
      #|  ],
      #|  "messages": {
      #|    "get": {
      #|      "request": [{"name": "id", "type": "int"}],
      #|      "response": "Item"
      #|    }
      #|  }
      #|}
    ),
  )
  let client_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Echo",
      #|  "namespace": "test.rpc",
      #|  "types": [
      #|    {"name": "Item", "type": "record", "fields": [
      #|      {"name": "id", "type": "long"},
      #|      {"name": "label", "type": "string"},
      #|      {"name": "tag", "type": "string", "default": "v2"}
      #|    ]}
      #|  ],
      #|  "messages": {
      #|    "get": {
      #|      "request": [{"name": "id", "type": "int"}],
      #|      "response": "Item"
      #|    }
      #|  }
      #|}
    ),
  )
  let server = @ipc.RpcServer::new(server_proto)
  server.register("get", (params, _meta) => {
    let id = match params.get("id") {
      Some(@schema.Datum::Int(v)) => v
      _ => 0
    }
    @ipc.CallOutcome::Success(
      @schema.Datum::Record({
        "id": @schema.Datum::Int(id),
        "label": @schema.Datum::String("item-\{id}"),
        "extra": @schema.Datum::String("server-only"),
      }),
    )
  })

  // Case 1: NONE -> automatic resend with clientProtocol -> success with Schema Resolution
  let srv_session = server.new_session(stateful=false)
  let cli_session = @ipc.ClientSession::new(client_proto, stateful=false)
  let mut exchanges = 0
  let resp = cli_session.call_with("get", { "id": @schema.Datum::Int(9) }, req_bytes => {
    exchanges += 1
    srv_session.handle_framed(req_bytes)
  })
  assert_eq(exchanges, 2)
  assert_eq(
    resp.unwrap().payload,
    @schema.Datum::Record({
      "id": @schema.Datum::Long(9L),
      "label": @schema.Datum::String("item-9"),
      "tag": @schema.Datum::String("v2"),
    }),
  )

  // Case 2: Fresh client whose protocol is already cached on server -> CLIENT + serverProtocol
  let cli2 = @ipc.ClientSession::new(client_proto, stateful=false)
  let mut exchanges2 = 0
  let resp2 = cli2.call_with("get", { "id": @schema.Datum::Int(12) }, req_bytes => {
    exchanges2 += 1
    srv_session.handle_framed(req_bytes)
  })
  assert_eq(exchanges2, 1)
  assert_eq(
    resp2.unwrap().payload,
    @schema.Datum::Record({
      "id": @schema.Datum::Long(12L),
      "label": @schema.Datum::String("item-12"),
      "tag": @schema.Datum::String("v2"),
    }),
  )
}

///|
test "stateful transport: ping, one-way produces no response after handshake" {
  let proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Notify",
      #|  "messages": {
      #|    "ack": {"request": [{"name": "seq", "type": "int"}], "response": "null", "one-way": true},
      #|    "echo": {"request": [{"name": "msg", "type": "string"}], "response": "string"}
      #|  }
      #|}
    ),
  )
  let server = @ipc.RpcServer::new(proto)
  let mut ack_count = 0
  server.register("ack", (_params, _meta) => {
    ack_count += 1
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })
  server.register("echo", (params, _meta) => {
    @ipc.CallOutcome::Success(params.get("msg").unwrap())
  })

  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)

  cli.ping_with(req => srv.handle_framed(req))
  assert_eq(cli.is_handshake_done(), true)

  let mut saw_none = false
  let ow_res = cli.call_with("ack", { "seq": @schema.Datum::Int(1) }, req => {
    let r = srv.handle_framed(req)
    if r is None {
      saw_none = true
    }
    r
  })
  assert_eq(saw_none, true)
  assert_eq(ow_res, None)
  assert_eq(ack_count, 1)

  let echo_res = cli.call_with("echo", { "msg": @schema.Datum::String("hi") }, req => {
    srv.handle_framed(req)
  })
  assert_eq(echo_res.unwrap().payload, @schema.Datum::String("hi"))
}
