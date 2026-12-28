///|
let http_boundary_proto : String =
  #|{
  #|  "protocol": "HttpBound",
  #|  "messages": {
  #|    "echo": {"request": [{"name": "s", "type": "string"}], "response": "string"},
  #|    "ping_ow": {"request": [], "response": "null", "one-way": true}
  #|  }
  #|}

///|
async test "http server returns 400 on malformed frame and 413 when exceeding FrameLimits" {
  let proto = @protocol.parse_protocol(http_boundary_proto)
  let rpc = @ipc.RpcServer::new(proto)
  rpc.register("echo", fn(p, _m) { @ipc.CallOutcome::Success(p["s"]) })
  let tight : @framing.FrameLimits = {
    max_frame_bytes: 64,
    max_chunk_bytes: 64,
    max_chunks: 4,
  }
  @async.with_task_group(group => {
    let srv = @http.AvroHttpServer::bind("127.0.0.1:0", rpc, limits=tight)
    let url = "http://127.0.0.1:\{srv.port()}/"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    // 400 on truncated malformed frame
    let (r400, _) = @ahttp.post(url, b"\x00\x00\x00\x10short")
    assert_eq(r400.code, 400)

    // 413 on huge body exceeding max_frame_bytes + 65536
    let huge = Bytes::make(70000, b'\x00')
    let (r413, _) = @ahttp.post(url, huge)
    assert_eq(r413.code, 413)
  })
}

///|
async test "http concurrent clients and client/server metadata interceptors" {
  let proto = @protocol.parse_protocol(http_boundary_proto)
  let rpc = @ipc.RpcServer::new(proto)
  rpc.add_interceptor(
    @ipc.ServerInterceptor::new(
      after_call=Some(fn(ctx, _o) {
        match ctx.request_meta.get("x-req-id") {
          Some(id) => ctx.response_meta["x-resp-id"] = id
          None => ()
        }
      }),
    ),
  )
  rpc.register("echo", fn(p, _m) { @ipc.CallOutcome::Success(p["s"]) })
  rpc.register("ping_ow", fn(_p, _m) {
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })

  @async.with_task_group(group => {
    let srv = @http.AvroHttpServer::bind("127.0.0.1:0", rpc)
    let url = "http://127.0.0.1:\{srv.port()}/"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    let ok_flags : FixedArray[Bool] = FixedArray::make(6, false)
    @async.with_task_group(cg => {
      for i in 0..<6 {
        let idx = i
        cg.spawn_bg(() => {
          let cli = @http.AvroHttpClient::new(url, proto)
          cli.add_interceptor(
            @ipc.ClientInterceptor::new(
              before_send=Some(fn(_m, meta) { meta["x-req-id"] = b"req-tag" }),
            ),
          )
          let r = cli
            .call("echo", { "s": @schema.Datum::String("c\{idx}") })
            .unwrap()
          if !r.is_error && r.payload == @schema.Datum::String("c\{idx}") {
            ok_flags[idx] = true
          }
        })
      }
    })
    for i in 0..<6 {
      assert_true(ok_flags[i])
    }
  })
}
