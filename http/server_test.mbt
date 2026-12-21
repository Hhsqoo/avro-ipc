///|
async test "http server returns 200 avro/binary for normal and error responses, 405 for GET" {
  let proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Svc",
      #|  "types": [
      #|    {"name": "SvcErr", "type": "error", "fields": [{"name": "msg", "type": "string"}]}
      #|  ],
      #|  "messages": {
      #|    "echo": {"request": [{"name": "s", "type": "string"}], "response": "string"},
      #|    "fail": {"request": [], "response": "null", "errors": ["SvcErr"]}
      #|  }
      #|}
    ),
  )
  let rpc_srv = @ipc.RpcServer::new(proto)
  rpc_srv.register("echo", (params, _meta) => {
    @ipc.CallOutcome::Success(params.get("s").unwrap())
  })
  rpc_srv.register("fail", (_params, _meta) => {
    @ipc.CallOutcome::AppError(
      0,
      @schema.Datum::Record({ "msg": @schema.Datum::String("expected failure") }),
    )
  })

  @async.with_task_group(group => {
    let srv = @http.AvroHttpServer::bind("127.0.0.1:0", rpc_srv)
    let port = srv.port()
    let url = "http://127.0.0.1:\{port}/"
    group.spawn_bg(no_wait=true, () => {
      defer srv.close()
      srv.serve_forever()
    })

    // GET must return 405
    let (get_resp, _) = @ahttp.get(url)
    assert_eq(get_resp.code, 405)

    // Normal call returns HTTP 200 + avro/binary
    let cli = @ipc.ClientSession::new(proto, stateful=false)
    let req_bytes = cli.build_request_frame("echo", {
      "s": @schema.Datum::String("hello-http"),
    })
    let ct_key = @ahttp.CaseInsensitiveString("Content-Type")
    let (ok_http, ok_body) = @ahttp.post(
      url,
      req_bytes,
      headers=Map([(ct_key, @http.avro_content_type)]),
    )
    assert_eq(ok_http.code, 200)
    assert_eq(ok_http.headers.get(ct_key), Some(@http.avro_content_type))
    match cli.process_response_frame("echo", ok_body.binary()) {
      @ipc.ClientStep::Completed(Some(r)) => {
        assert_eq(r.is_error, false)
        assert_eq(r.payload, @schema.Datum::String("hello-http"))
      }
      _ => fail("expected completed normal response")
    }

    // Avro business error MUST STILL return HTTP 200 + avro/binary!
    let err_req = cli.build_request_frame("fail", Map([]))
    let (err_http, err_body) = @ahttp.post(
      url,
      err_req,
      headers=Map([(ct_key, @http.avro_content_type)]),
    )
    assert_eq(err_http.code, 200)
    assert_eq(err_http.headers.get(ct_key), Some(@http.avro_content_type))
    match cli.process_response_frame("fail", err_body.binary()) {
      @ipc.ClientStep::Completed(Some(r)) => {
        assert_eq(r.is_error, true)
        assert_eq(
          r.payload,
          @schema.Datum::Union(
            1,
            @schema.Datum::Record({
              "msg": @schema.Datum::String("expected failure"),
            }),
          ),
        )
      }
      _ => fail("expected completed error response")
    }
  })
}
