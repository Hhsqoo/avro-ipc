///|
/// Errors produced by the Avro HTTP transport client or server.
#derive(Eq, Debug)
pub(all) suberror HttpTransportError {
  HttpStatus(Int32, String)
  IpcFailure(@ipc.IpcError)
  TransportFailure(String)
}

///|
pub let avro_content_type : String = "avro/binary"

///|
/// Stateless HTTP POST (Content-Type: avro/binary) Avro RPC server.
pub struct AvroHttpServer {
  rpc_server : @ipc.RpcServer
  http_server : @ahttp.Server
  chunk_size : Int32
}

///|
/// Binds an AvroHttpServer to the given host:port address.
pub async fn AvroHttpServer::bind(
  addr : String,
  rpc_server : @ipc.RpcServer,
  chunk_size~ : Int32 = 0,
) -> AvroHttpServer {
  let parsed_addr = @socket.Addr::parse(addr)
  let http_server = @ahttp.Server(parsed_addr, reuse_addr=true)
  { rpc_server, http_server, chunk_size, }
}

///|
pub fn AvroHttpServer::port(self : AvroHttpServer) -> Int32 {
  self.http_server.addr.port()
}

///|
pub fn AvroHttpServer::close(self : AvroHttpServer) -> Unit {
  self.http_server.close()
}

///|
pub async fn AvroHttpServer::serve_forever(self : AvroHttpServer) -> Unit {
  let ct_key = @ahttp.CaseInsensitiveString("Content-Type")
  self.http_server.run_forever((req, body, conn) => {
    if req.meth != @ahttp.RequestMethod::Post {
      conn.send_response(
        405,
        "Method Not Allowed",
        extra_headers=Map([(ct_key, "text/plain")]),
      )
      conn.write("Avro HTTP transport requires POST")
      conn.end_response()
      return
    }
    let raw_req = body.read_all().binary()
    let session = self.rpc_server.new_session(
      stateful=false,
      chunk_size=self.chunk_size,
    )
    let handled = Ok(session.handle_framed(raw_req)) catch { e => Err(e) }
    match handled {
      Ok(Some(resp_bytes)) => {
        // Avro 1.12.0 spec: both normal and error Avro responses MUST use HTTP 200 OK
        // with Content-Type: avro/binary.
        conn.send_response(
          200,
          "OK",
          extra_headers=Map([
            (ct_key, avro_content_type),
            (
              @ahttp.CaseInsensitiveString("Content-Length"),
              resp_bytes.length().to_string(),
            ),
          ]),
        )
        conn.write(resp_bytes)
        conn.end_response()
      }
      Ok(None) => {
        conn.send_response(
          200,
          "OK",
          extra_headers=Map([(ct_key, avro_content_type)]),
        )
        conn.end_response()
      }
      Err(_) => {
        conn.send_response(
          400,
          "Bad Request",
          extra_headers=Map([(ct_key, "text/plain")]),
        )
        conn.write("malformed Avro IPC request")
        conn.end_response()
      }
    }
  })
}
