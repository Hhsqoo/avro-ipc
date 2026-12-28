///|
let transport_bench_proto : String =
  #|{
  #|  "protocol": "TransportBench",
  #|  "messages": {
  #|    "add": {
  #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
  #|      "response": "int"
  #|    }
  #|  }
  #|}

///|
async fn main {
  let proto = @protocol.parse_protocol(transport_bench_proto)
  let rpc = @ipc.RpcServer::new(proto)
  rpc.register("add", fn(params, _meta) {
    match (params["a"], params["b"]) {
      (@schema.Datum::Int(a), @schema.Datum::Int(b)) =>
        @ipc.CallOutcome::Success(@schema.Datum::Int(a + b))
      _ => @ipc.CallOutcome::SystemError("bad args")
    }
  })

  let n_http = 200
  let n_tcp = 1000

  @async.with_task_group(group => {
    // 1. Stateless HTTP RPC loopback benchmark
    let http_srv = @avro_http.AvroHttpServer::bind("127.0.0.1:0", rpc)
    let http_url = "http://127.0.0.1:\{http_srv.port()}/"
    group.spawn_bg(no_wait=true, () => {
      defer http_srv.close()
      http_srv.serve_forever()
    })
    let http_cli = @avro_http.AvroHttpClient::new(http_url, proto)
    http_cli.ping() // warm up
    let t0 = @async.now()
    for i in 0..<n_http {
      let r = http_cli
        .call("add", { "a": @schema.Datum::Int(i), "b": @schema.Datum::Int(1) })
        .unwrap()
      if r.is_error {
        abort("unexpected error in HTTP bench")
      }
    }
    let http_ms = @async.now() - t0
    let http_us = http_ms.to_double() * 1000.0 / n_http.to_double()
    let http_rps = if http_ms > 0L {
      n_http.to_double() * 1000.0 / http_ms.to_double()
    } else {
      0.0
    }
    println(
      "[loopback HTTP stateless] \{n_http} calls in \{http_ms} ms | avg=\{http_us} us/call | throughput=\{http_rps} calls/sec",
    )

    // 2. Stateful TCP Socket RPC loopback benchmark
    let tcp_srv = @avro_socket.AvroSocketServer::bind("127.0.0.1:0", rpc)
    let tcp_addr = "127.0.0.1:\{tcp_srv.port()}"
    group.spawn_bg(no_wait=true, () => {
      defer tcp_srv.close()
      tcp_srv.serve_forever()
    })
    let tcp_cli = @avro_socket.AvroSocketClient::connect(tcp_addr, proto)
    defer tcp_cli.close()
    tcp_cli.ping() // warm up & establish stateful handshake
    let t1 = @async.now()
    for i in 0..<n_tcp {
      let r = tcp_cli
        .call("add", { "a": @schema.Datum::Int(i), "b": @schema.Datum::Int(1) })
        .unwrap()
      if r.is_error {
        abort("unexpected error in TCP bench")
      }
    }
    let tcp_ms = @async.now() - t1
    let tcp_us = tcp_ms.to_double() * 1000.0 / n_tcp.to_double()
    let tcp_rps = if tcp_ms > 0L {
      n_tcp.to_double() * 1000.0 / tcp_ms.to_double()
    } else {
      0.0
    }
    println(
      "[loopback TCP stateful]   \{n_tcp} calls in \{tcp_ms} ms | avg=\{tcp_us} us/call | throughput=\{tcp_rps} calls/sec",
    )
  })
}
