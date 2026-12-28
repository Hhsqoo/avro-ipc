///|
let bench_rpc_proto_json : String =
  #|{
  #|  "protocol": "BenchSvc",
  #|  "types": [
  #|    {"type": "error", "name": "BenchErr", "fields": [{"name": "msg", "type": "string"}]}
  #|  ],
  #|  "messages": {
  #|    "add": {
  #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
  #|      "response": "int"
  #|    },
  #|    "fail": {
  #|      "request": [],
  #|      "response": "null",
  #|      "errors": ["BenchErr"]
  #|    }
  #|  }
  #|}

///|
let bench_rpc_client_v2_json : String =
  #|{
  #|  "protocol": "BenchSvc",
  #|  "messages": {
  #|    "add": {
  #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
  #|      "response": "long"
  #|    }
  #|  }
  #|}

///|
test "bench ipc stateful established RPC roundtrip" (b : @bench.T) {
  let proto = @protocol.parse_protocol(bench_rpc_proto_json)
  let server = @ipc.RpcServer::new(proto)
  server.register("add", fn(params, _meta) {
    match (params["a"], params["b"]) {
      (@schema.Datum::Int(x), @schema.Datum::Int(y)) =>
        @ipc.CallOutcome::Success(@schema.Datum::Int(x + y))
      _ => @ipc.CallOutcome::SystemError("bad")
    }
  })
  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)
  cli.ping_with(req => srv.handle_framed(req))
  let args : Map[String, @schema.Datum] = {
    "a": @schema.Datum::Int(19),
    "b": @schema.Datum::Int(23),
  }
  b.bench(fn() {
    let r = cli.call_with("add", args, req => srv.handle_framed(req)) catch {
      _ => None
    }
    b.keep(r)
  })
}

///|
test "bench ipc stateless NONE handshake + retry roundtrip" (b : @bench.T) {
  let srv_proto = @protocol.parse_protocol(bench_rpc_proto_json)
  let cli_proto = @protocol.parse_protocol(bench_rpc_client_v2_json)
  let args : Map[String, @schema.Datum] = {
    "a": @schema.Datum::Int(19),
    "b": @schema.Datum::Int(23),
  }
  b.bench(fn() {
    let server = @ipc.RpcServer::new(srv_proto)
    server.register("add", fn(params, _meta) {
      match (params["a"], params["b"]) {
        (@schema.Datum::Int(x), @schema.Datum::Int(y)) =>
          @ipc.CallOutcome::Success(@schema.Datum::Int(x + y))
        _ => @ipc.CallOutcome::SystemError("bad")
      }
    })
    let cli = @ipc.ClientSession::new(cli_proto, stateful=false)
    let r = cli.call_with("add", args, req => {
      server.new_session(stateful=false).handle_framed(req)
    }) catch {
      _ => None
    }
    b.keep(r)
  })
}

///|
test "bench ipc stateful typed AppError response roundtrip" (b : @bench.T) {
  let proto = @protocol.parse_protocol(bench_rpc_proto_json)
  let server = @ipc.RpcServer::new(proto)
  server.register("fail", fn(_params, _meta) {
    @ipc.CallOutcome::AppError(
      0,
      @schema.Datum::Record({ "msg": @schema.Datum::String("err") }),
    )
  })
  let srv = server.new_session(stateful=true)
  let cli = @ipc.ClientSession::new(proto, stateful=true)
  cli.ping_with(req => srv.handle_framed(req))
  let empty : Map[String, @schema.Datum] = Map([])
  b.bench(fn() {
    let r = cli.call_with("fail", empty, req => srv.handle_framed(req)) catch {
      _ => None
    }
    b.keep(r)
  })
}
