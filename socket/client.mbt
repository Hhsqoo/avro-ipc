///|
/// Stateful Apache Avro 1.12.0 TCP Socket RPC client.
/// Maintains a persistent TCP connection and stateful ClientSession so the Avro
/// handshake runs once and subsequent RPCs send pure call frames.
pub struct AvroSocketClient {
  conn : @async_socket.Tcp
  session : @ipc.ClientSession
  limits : @framing.FrameLimits
}

///|
/// Connects to a stateful Avro TCP Socket RPC server at addr (e.g. "127.0.0.1:9000").
pub async fn AvroSocketClient::connect(
  addr : String,
  local_protocol : @protocol.Protocol,
  chunk_size~ : Int32 = 0,
  limits~ : @framing.FrameLimits = @framing.FrameLimits::default(),
  max_handshake_retries~ : Int32 = 1,
) -> AvroSocketClient raise SocketTransportError {
  let parsed = @async_socket.Addr::parse(addr) catch {
    e => raise TransportFailure("invalid address '\{addr}': \{e}")
  }
  let conn = @async_socket.Tcp::connect(parsed) catch {
    e => raise TransportFailure("TCP connect failed: \{e}")
  }
  let session = @ipc.ClientSession::new(
    local_protocol,
    stateful=true,
    chunk_size~,
    frame_limits=limits,
    max_handshake_retries~,
  )
  { conn, session, limits, }
}

///|
/// Attaches a client-side RPC interceptor to the underlying ClientSession.
pub fn AvroSocketClient::add_interceptor(
  self : AvroSocketClient,
  interceptor : @ipc.ClientInterceptor,
) -> Unit {
  self.session.add_interceptor(interceptor)
}

///|
/// Returns the negotiated remote server protocol, if handshake has completed.
pub fn AvroSocketClient::remote_protocol(
  self : AvroSocketClient,
) -> @protocol.Protocol? {
  self.session.remote_protocol()
}

///|
/// Returns true once the stateful TCP connection has completed Avro handshake.
pub fn AvroSocketClient::is_handshake_done(self : AvroSocketClient) -> Bool {
  self.session.is_handshake_done()
}

///|
/// Returns a snapshot of this client's cumulative RPC and handshake metrics.
pub fn AvroSocketClient::metrics(
  self : AvroSocketClient,
) -> @ipc.SessionMetrics {
  self.session.metrics()
}

///|
/// Closes the persistent TCP connection.
pub fn AvroSocketClient::close(self : AvroSocketClient) -> Unit {
  self.conn.close()
}

///|
async fn AvroSocketClient::send_and_recv(
  self : AvroSocketClient,
  req_frame : Bytes,
) -> Bytes raise SocketTransportError {
  self.conn.write(req_frame) catch {
    e => raise TransportFailure("TCP write failed: \{e}")
  }
  match read_avro_frame(self.conn, self.limits) {
    Some(resp) => resp
    None => raise TransportFailure("server closed TCP connection unexpectedly")
  }
}

///|
/// Invokes an Avro RPC message over the persistent stateful TCP connection.
/// Returns None for one-way messages (without waiting for a response once handshake is established).
pub async fn AvroSocketClient::call(
  self : AvroSocketClient,
  message_name : String,
  params : Map[String, @schema.Datum],
  meta~ : Map[String, Bytes] = Map([]),
) -> @ipc.CallResponse? raise SocketTransportError {
  let effective_meta : Map[String, Bytes] = Map([])
  for k, v in meta {
    effective_meta[k] = v
  }
  for ic in self.session.interceptors {
    match ic.before_send {
      Some(f) => f(message_name, effective_meta)
      None => ()
    }
  }
  if message_name.length() > 0 {
    self.session.stats.calls_total += 1L
  }
  if self.session.is_stateful_one_way_ready(message_name) {
    let req_frame = self.session.build_request_frame(
      message_name,
      params,
      meta=effective_meta,
    ) catch {
      e => raise IpcFailure(e)
    }
    self.conn.write(req_frame) catch {
      e => raise TransportFailure("TCP write failed on one-way call: \{e}")
    }
    self.session.stats.one_way_calls += 1L
    self.session.stats.calls_succeeded += 1L
    for ic in self.session.interceptors {
      match ic.after_receive {
        Some(f) => f(message_name, None)
        None => ()
      }
    }
    return None
  }
  let mut attempt = 0
  let mut include_proto = false
  while true {
    let req_frame = self.session.build_request_frame(
      message_name,
      params,
      meta=effective_meta,
      include_client_protocol=include_proto,
    ) catch {
      e => raise IpcFailure(e)
    }
    let resp_bytes = self.send_and_recv(req_frame)
    let step = self.session.process_response_frame(message_name, resp_bytes) catch {
      e => raise IpcFailure(e)
    }
    match step {
      @ipc.Completed(r) => {
        if message_name.length() > 0 {
          match r {
            None => {
              self.session.stats.one_way_calls += 1L
              self.session.stats.calls_succeeded += 1L
            }
            Some(cr) =>
              if cr.is_error {
                self.session.stats.calls_app_error += 1L
              } else {
                self.session.stats.calls_succeeded += 1L
              }
          }
        }
        for ic in self.session.interceptors {
          match ic.after_receive {
            Some(f) => f(message_name, r)
            None => ()
          }
        }
        return r
      }
      @ipc.RetryWithProtocol => {
        self.session.stats.handshakes_none += 1L
        if attempt >= self.session.max_handshake_retries {
          raise IpcFailure(
            @ipc.HandshakeFailed(
              "server returned NONE after \{attempt} handshake retry attempt(s)",
            ),
          )
        }
        attempt += 1
        include_proto = true
      }
    }
  }
  None
}

///|
/// Performs an empty-message handshake ping over the TCP connection.
pub async fn AvroSocketClient::ping(
  self : AvroSocketClient,
) -> Unit raise SocketTransportError {
  ignore(self.call("", Map([])))
}
