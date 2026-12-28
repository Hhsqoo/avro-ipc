///|
/// Errors raised by the Avro stateful TCP Socket transport.
#derive(Eq, Debug)
pub(all) suberror SocketTransportError {
  IpcFailure(@ipc.IpcError)
  TransportFailure(String)
}

///|
/// Reads one complete length-prefixed Avro frame from a TCP stream while
/// enforcing FrameLimits before allocating chunk buffers.
/// Returns None on clean EOF at a frame boundary.
async fn read_avro_frame(
  conn : @async_socket.Tcp,
  limits : @framing.FrameLimits,
) -> Bytes? raise SocketTransportError {
  let raw = Buffer(capacity=128)
  let mut total_bytes = 0
  let mut chunk_count = 0
  let mut started = false
  while true {
    let hdr = if !started {
      let first = conn.read_some(max_len=4) catch { _ => return None }
      match first {
        None => return None
        Some(chunk) =>
          if chunk.length() == 0 {
            return None
          } else if chunk.length() == 4 {
            chunk
          } else {
            let rem = conn.read_exactly(4 - chunk.length()) catch {
              e => raise TransportFailure("truncated frame header: \{e}")
            }
            let hb = Buffer(capacity=4)
            hb.write_bytesview(chunk)
            hb.write_bytesview(rem)
            hb.to_bytes()
          }
      }
    } else {
      conn.read_exactly(4) catch {
        e => raise TransportFailure("truncated frame header: \{e}")
      }
    }
    started = true
    let len = (hdr[0].to_int() << 24) |
      (hdr[1].to_int() << 16) |
      (hdr[2].to_int() << 8) |
      hdr[3].to_int()
    if len < 0 {
      raise IpcFailure(@ipc.FramingFailure(@framing.InvalidBufferLength(len)))
    }
    raw.write_bytesview(hdr)
    if len == 0 {
      return Some(raw.to_bytes())
    }
    chunk_count += 1
    if chunk_count > limits.max_chunks {
      raise IpcFailure(
        @ipc.FramingFailure(
          @framing.FrameLimitExceeded(
            "chunk count \{chunk_count} exceeds max_chunks \{limits.max_chunks}",
          ),
        ),
      )
    }
    if len > limits.max_chunk_bytes {
      raise IpcFailure(
        @ipc.FramingFailure(
          @framing.FrameLimitExceeded(
            "chunk length \{len} exceeds max_chunk_bytes \{limits.max_chunk_bytes}",
          ),
        ),
      )
    }
    if total_bytes.to_int64() + len.to_int64() >
      limits.max_frame_bytes.to_int64() {
      raise IpcFailure(
        @ipc.FramingFailure(
          @framing.FrameLimitExceeded(
            "frame size exceeds max_frame_bytes \{limits.max_frame_bytes}",
          ),
        ),
      )
    }
    let body = conn.read_exactly(len) catch {
      e => raise TransportFailure("truncated frame payload: \{e}")
    }
    raw.write_bytesview(body)
    total_bytes += len
  }
  None
}

///|
/// Stateful Apache Avro 1.12.0 TCP Socket RPC server.
/// Each accepted TCP connection gets its own stateful ServerSession so handshake
/// occurs once per connection and subsequent calls omit handshake headers.
pub struct AvroSocketServer {
  rpc_server : @ipc.RpcServer
  tcp_server : @async_socket.TcpServer
  chunk_size : Int32
  limits : @framing.FrameLimits
}

///|
/// Binds a stateful Avro TCP Socket RPC server on addr (e.g. "127.0.0.1:0").
pub async fn AvroSocketServer::bind(
  addr : String,
  rpc_server : @ipc.RpcServer,
  chunk_size~ : Int32 = 0,
  limits~ : @framing.FrameLimits = @framing.FrameLimits::default(),
) -> AvroSocketServer {
  let parsed = @async_socket.Addr::parse(addr)
  let tcp_server = @async_socket.TcpServer::TcpServer(parsed, reuse_addr=true)
  { rpc_server, tcp_server, chunk_size, limits, }
}

///|
/// Returns the bound TCP port (useful when binding to port 0).
pub fn AvroSocketServer::port(self : AvroSocketServer) -> Int32 {
  self.tcp_server.addr.port()
}

///|
/// Closes the underlying listening TCP socket.
pub fn AvroSocketServer::close(self : AvroSocketServer) -> Unit {
  self.tcp_server.close()
}

///|
/// Accepts and serves stateful TCP client connections concurrently until cancelled or closed.
pub async fn AvroSocketServer::serve_forever(self : AvroSocketServer) -> Unit {
  let rpc_server = self.rpc_server
  let chunk_size = self.chunk_size
  let limits = self.limits
  self.tcp_server.run_forever(allow_failure=true, async fn(conn, _peer) {
    defer conn.close()
    let session = rpc_server.new_session(
      stateful=true,
      chunk_size~,
      frame_limits=Some(limits),
    )
    while true {
      let frame_opt = read_avro_frame(conn, limits) catch { _ => return }
      match frame_opt {
        None => return
        Some(req_frame) => {
          let resp_opt = session.handle_framed(req_frame) catch { _ => return }
          match resp_opt {
            Some(resp_frame) => conn.write(resp_frame) catch { _ => return }
            None => () // Stateful one-way call: spec forbids sending any response
          }
        }
      }
    }
  })
}
