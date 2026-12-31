///|
/// HTTP content type used for binary Avro RPC messages: `avro/binary`.
pub let avro_content_type : String = "avro/binary"

///|
/// Errors raised by the Avro HTTP RPC transport.
#derive(Eq, Debug)
pub(all) suberror HttpTransportError {
  HttpStatus(Int32, String)
  IpcFailure(@ipc.IpcError)
  TransportFailure(String)
}

///|
/// Apache Avro 1.12.0 stateless HTTP RPC server backed by moonbitlang/async/http.
pub struct AvroHttpServer {
  rpc_server : @ipc.RpcServer
  http_server : @ahttp.Server
  chunk_size : Int32
  limits : @framing.FrameLimits
}

///|
/// Binds an Avro HTTP RPC server on addr (e.g. "127.0.0.1:0").
pub async fn AvroHttpServer::bind(
  addr : String,
  rpc_server : @ipc.RpcServer,
  chunk_size~ : Int32 = 0,
  limits~ : @framing.FrameLimits = @framing.FrameLimits::default(),
) -> AvroHttpServer {
  let parsed = @socket.Addr::parse(addr)
  let http_server = @ahttp.Server::Server(parsed, reuse_addr=true)
  { rpc_server, http_server, chunk_size, limits, }
}

///|
/// Returns the local TCP port on which this HTTP server is listening.
pub fn AvroHttpServer::port(self : AvroHttpServer) -> Int32 {
  self.http_server.addr.port()
}

///|
/// Closes the underlying HTTP server.
pub fn AvroHttpServer::close(self : AvroHttpServer) -> Unit {
  self.http_server.close()
}

///|
/// Serves stateless Avro RPC requests over HTTP POST in a fresh server session per request.
/// Responds with 413 for oversized bodies, 400 for framing or protocol errors,
/// and 405 for methods other than POST.
pub async fn AvroHttpServer::serve_forever(self : AvroHttpServer) -> Unit {
  let rpc_server = self.rpc_server
  let chunk_size = self.chunk_size
  let limits = self.limits
  self.http_server.run_forever((req, body, conn) => {
    match req.meth {
      @ahttp.Post => {
        let req_bytes = body.read_all().binary()
        if req_bytes.length() > limits.max_frame_bytes + 65536 {
          conn.send_response(413, "Payload Too Large", extra_headers={
            "Content-Type": "text/plain",
          })
          conn.write("Avro HTTP request exceeds configured FrameLimits")
          conn.end_response()
          return
        }
        let session = rpc_server.new_session(
          stateful=false,
          chunk_size~,
          frame_limits=Some(limits),
        )
        let resp_res = Ok(session.handle_framed(req_bytes)) catch {
          e => Err(e)
        }
        match resp_res {
          Ok(Some(resp_frame)) => {
            conn.send_response(200, "OK", extra_headers={
              "Content-Type": avro_content_type,
            })
            conn.write(resp_frame)
            conn.end_response()
          }
          Ok(None) => {
            conn.send_response(200, "OK", extra_headers={
              "Content-Type": avro_content_type,
            })
            conn.end_response()
          }
          Err(_) => {
            conn.send_response(400, "Bad Request", extra_headers={
              "Content-Type": "text/plain",
            })
            conn.write("Avro IPC framing/protocol error")
            conn.end_response()
          }
        }
      }
      _ => {
        conn.send_response(405, "Method Not Allowed", extra_headers={
          "Allow": "POST",
        })
        conn.write("Avro HTTP RPC requires POST")
        conn.end_response()
      }
    }
  })
}
