///|
async test "http client-server end-to-end: normal, error on 200, one-way, ping, chunked, evolution" {
  let server_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "namespace": "org.example.avro",
      #|  "protocol": "Math",
      #|  "types": [
      #|    {"name": "Result", "type": "record", "fields": [
      #|      {"name": "value", "type": "int"},
      #|      {"name": "note", "type": "string"}
      #|    ]},
      #|    {"name": "MathError", "type": "error", "fields": [
      #|      {"name": "detail", "type": "string"}
      #|    ]}
      #|  ],
      #|  "messages": {
      #|    "add": {
      #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
      #|      "response": "Result",
      #|      "errors": ["MathError"]
      #|    },
      #|    "notify": {
      #|      "request": [{"name": "msg", "type": "string"}],
      #|      "response": "null",
      #|      "one-way": true
      #|    }
      #|  }
      #|}
    ),
  )
  // Client protocol has evolved Result (int->long, note dropped, source defaulted)
  let client_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "namespace": "org.example.avro",
      #|  "protocol": "Math",
      #|  "types": [
      #|    {"name": "Result", "type": "record", "fields": [
      #|      {"name": "value", "type": "long"},
      #|      {"name": "source", "type": "string", "default": "http-rpc"}
      #|    ]},
      #|    {"name": "MathError", "type": "error", "fields": [
      #|      {"name": "detail", "type": "string"}
      #|    ]}
      #|  ],
      #|  "messages": {
      #|    "add": {
      #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
      #|      "response": "Result",
      #|      "errors": ["MathError"]
      #|    },
      #|    "notify": {
      #|      "request": [{"name": "msg", "type": "string"}],
      #|      "response": "null",
      #|      "one-way": true
      #|    }
      #|  }
      #|}
    ),
  )

  let rpc_srv = @ipc.RpcServer::new(server_proto)
  let mut notified = ""
  rpc_srv.register("add", (params, _meta) => {
    match (params.get("a"), params.get("b")) {
      (Some(@schema.Datum::Int(a)), Some(@schema.Datum::Int(b))) =>
        if a < 0 || b < 0 {
          @ipc.CallOutcome::AppError(
            0,
            @schema.Datum::Record({
              "detail": @schema.Datum::String("negative input"),
            }),
          )
        } else {
          @ipc.CallOutcome::Success(
            @schema.Datum::Record({
              "value": @schema.Datum::Int(a + b),
              "note": @schema.Datum::String("ok"),
            }),
          )
        }
      _ => @ipc.CallOutcome::SystemError("bad params")
    }
  })
  rpc_srv.register("notify", (params, _meta) => {
    match params.get("msg") {
      Some(@schema.Datum::String(s)) => notified = s
      _ => ()
    }
    @ipc.CallOutcome::Success(@schema.Datum::Null)
  })

  @async.with_task_group(group => {
    // Enable multi-buffer chunking on both sides
    let srv = @http.AvroHttpServer::bind("127.0.0.1:0", rpc_srv, chunk_size=11)
    let port = srv.port()
    let url = "http://127.0.0.1:\{port}/"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    let client = @http.AvroHttpClient::new(url, client_proto, chunk_size=9)

    // 1. Ping establishes remote protocol cache
    client.ping()
    assert_true(client.remote_protocol() is Some(_))

    // 2. Normal call with schema evolution (int->long + default field)
    let ok_res = client
      .call("add", { "a": @schema.Datum::Int(20), "b": @schema.Datum::Int(22) })
      .unwrap()
    assert_eq(ok_res.is_error, false)
    assert_eq(
      ok_res.payload,
      @schema.Datum::Record({
        "value": @schema.Datum::Long(42L),
        "source": @schema.Datum::String("http-rpc"),
      }),
    )

    // 3. Declared Avro error over HTTP 200
    let err_res = client
      .call("add", { "a": @schema.Datum::Int(-1), "b": @schema.Datum::Int(5) })
      .unwrap()
    assert_eq(err_res.is_error, true)
    assert_eq(
      err_res.payload,
      @schema.Datum::Union(
        1,
        @schema.Datum::Record({
          "detail": @schema.Datum::String("negative input"),
        }),
      ),
    )

    // 4. One-way notification over HTTP
    let ow_res = client.call("notify", { "msg": @schema.Datum::String("done") })
    assert_eq(ow_res, None)
    assert_eq(notified, "done")
  })
}

///|
async test "http client reports non-200 HTTP status explicitly" {
  let proto = @protocol.parse_protocol(
    (
      #|{"protocol": "Tiny", "messages": {"ok": {"request": [], "response": "null"}}}
    ),
  )
  @async.with_task_group(group => {
    let raw_srv = @ahttp.Server(@socket.Addr::parse("127.0.0.1:0"))
    let port = raw_srv.addr.port()
    group.spawn_bg(no_wait=true, () => {
      defer raw_srv.close()
      raw_srv.run_forever((_req, _body, conn) => {
        conn.send_response(503, "Service Unavailable")
        conn.end_response()
      })
    })
    let client = @http.AvroHttpClient::new("http://127.0.0.1:\{port}/", proto)
    let res = Ok(client.call("ok", Map([]))) catch { e => Err(e) }
    assert_true(res is Err(@http.HttpStatus(503, _)))
  })
}

///|
async test "http concurrent requests, custom metadata passthrough, and large chunked payload" {
  let proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Bulk",
      #|  "messages": {
      #|    "echoBytes": {
      #|      "request": [{"name": "data", "type": "bytes"}],
      #|      "response": "bytes"
      #|    }
      #|  }
      #|}
    ),
  )
  let rpc_srv = @ipc.RpcServer::new(proto)
  rpc_srv.register_with_meta("echoBytes", (params, req_meta) => {
    let tag = req_meta.get("req-tag").unwrap_or(b"")
    (
      @ipc.CallOutcome::Success(params.get("data").unwrap()),
      { "resp-tag": tag },
    )
  })

  @async.with_task_group(group => {
    let srv = @http.AvroHttpServer::bind(
      "127.0.0.1:0",
      rpc_srv,
      chunk_size=1500,
    )
    let port = srv.port()
    let url = "http://127.0.0.1:\{port}/"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    // 1. Large payload (70 KB) with multi-buffer chunked framing + metadata passthrough
    let big_arr : FixedArray[Byte] = FixedArray::make(70000, b'\x00')
    for i in 0..<70000 {
      big_arr[i] = (i % 251).to_byte()
    }
    let big_bytes = Bytes::from_array(big_arr)
    let client = @http.AvroHttpClient::new(url, proto, chunk_size=1024)
    let big_resp = client
      .call("echoBytes", { "data": @schema.Datum::Bytes(big_bytes) }, meta={
        "req-tag": b"large-70k",
      })
      .unwrap()
    assert_eq(big_resp.is_error, false)
    assert_eq(big_resp.payload, @schema.Datum::Bytes(big_bytes))
    assert_eq(big_resp.meta.get("resp-tag"), Some(b"large-70k"))

    // 2. Concurrent HTTP RPC requests against the same server
    let completed : FixedArray[Bool] = FixedArray::make(8, false)
    @async.with_task_group(workers => {
      for i in 0..<8 {
        let idx = i
        workers.spawn_bg(() => {
          let c = @http.AvroHttpClient::new(url, proto, chunk_size=64)
          let payload = Bytes::from_array([idx.to_byte(), b'\xaa', b'\x55'])
          let r = c
            .call("echoBytes", { "data": @schema.Datum::Bytes(payload) }, meta={
              "req-tag": payload,
            })
            .unwrap()
          assert_eq(r.is_error, false)
          assert_eq(r.payload, @schema.Datum::Bytes(payload))
          assert_eq(r.meta.get("resp-tag"), Some(payload))
          completed[idx] = true
        })
      }
    })
    for i in 0..<8 {
      assert_eq(completed[i], true)
    }
  })
}

///|
async test "http client distinguishes 404, 405, and 500 HTTP status errors" {
  let proto = @protocol.parse_protocol(
    (
      #|{"protocol": "Tiny", "messages": {"ok": {"request": [], "response": "null"}}}
    ),
  )
  for code in [404, 405, 500] {
    @async.with_task_group(group => {
      let raw_srv = @ahttp.Server(@socket.Addr::parse("127.0.0.1:0"))
      let port = raw_srv.addr.port()
      group.spawn_bg(no_wait=true, () => {
        defer raw_srv.close()
        raw_srv.run_forever((_req, _body, conn) => {
          conn.send_response(code, "Err")
          conn.end_response()
        })
      })
      let client = @http.AvroHttpClient::new("http://127.0.0.1:\{port}/", proto)
      let res = Ok(client.call("ok", Map([]))) catch { e => Err(e) }
      assert_true(res is Err(@http.HttpStatus(c, _)) && c == code)
    })
  }
}
