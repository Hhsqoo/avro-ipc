///|
/// Outcome returned by an RPC handler: a success value, an application error with its
/// error-union branch index and value, or a system-error message.
#derive(Eq, Debug)
pub(all) enum CallOutcome {
  Success(@schema.Datum)
  AppError(Int32, @schema.Datum)
  SystemError(String)
}

///|
/// Transport-independent Avro RPC server holding the local protocol, cached remote protocols,
/// message handlers, interceptors, decoding limits, and metrics.
pub struct RpcServer {
  local_protocol : @protocol.Protocol
  remote_cache : @protocol.ProtocolCache
  handlers : Map[
    String,
    (Map[String, @schema.Datum], Map[String, Bytes]) -> (
      CallOutcome,
      Map[String, Bytes],
    ),
  ]
  interceptors : Array[ServerInterceptor]
  frame_limits : @framing.FrameLimits
  decode_limits : @schema.DecodeLimits
  stats : SessionMetrics
}

///|
/// Creates an RPC server for `local_protocol`, preloads that protocol into its cache,
/// and applies the supplied framing and decoding limits.
pub fn RpcServer::new(
  local_protocol : @protocol.Protocol,
  frame_limits~ : @framing.FrameLimits = @framing.FrameLimits::default(),
  decode_limits~ : @schema.DecodeLimits = @schema.DecodeLimits::default(),
) -> RpcServer {
  let cache = @protocol.ProtocolCache::new()
  cache.put(local_protocol)
  {
    local_protocol,
    remote_cache: cache,
    handlers: Map([]),
    interceptors: [],
    frame_limits,
    decode_limits,
    stats: SessionMetrics::new(),
  }
}

///|
/// Attaches a server-side RPC interceptor invoked around every message dispatch.
pub fn RpcServer::add_interceptor(
  self : RpcServer,
  interceptor : ServerInterceptor,
) -> Unit {
  self.interceptors.push(interceptor)
}

///|
/// Returns a snapshot of this server's cumulative RPC and handshake metrics.
pub fn RpcServer::metrics(self : RpcServer) -> SessionMetrics {
  self.stats.snapshot()
}

///|
/// Registers a message handler returning a CallOutcome (with empty response metadata).
pub fn RpcServer::register(
  self : RpcServer,
  message_name : String,
  handler : (Map[String, @schema.Datum], Map[String, Bytes]) -> CallOutcome,
) -> Unit {
  self.handlers[message_name] = (params, req_meta) => {
    (handler(params, req_meta), Map([]))
  }
}

///|
/// Registers a message handler returning both a CallOutcome and custom response metadata.
pub fn RpcServer::register_with_meta(
  self : RpcServer,
  message_name : String,
  handler : (Map[String, @schema.Datum], Map[String, Bytes]) -> (
    CallOutcome,
    Map[String, Bytes],
  ),
) -> Unit {
  self.handlers[message_name] = handler
}

///|
/// Caches a remote protocol under its MD5 digest so clients using it can handshake
/// without transmitting the full protocol.
pub fn RpcServer::cache_remote_protocol(
  self : RpcServer,
  proto : @protocol.Protocol,
) -> Unit {
  self.remote_cache.put(proto)
}

///|
/// Server-side state for processing framed requests. A stateful session remembers the
/// remote protocol after its initial handshake; a stateless session expects a handshake on every request.
pub struct ServerSession {
  server : RpcServer
  stateful : Bool
  mut established_remote : @protocol.Protocol?
  chunk_size : Int32
  frame_limits : @framing.FrameLimits
}

///|
/// Creates a stateless server session by default, or a stateful one when `stateful` is true.
/// A positive `chunk_size` splits response payloads into chunks of at most that many bytes;
/// `frame_limits` defaults to the server's limits.
pub fn RpcServer::new_session(
  self : RpcServer,
  stateful~ : Bool = false,
  chunk_size~ : Int32 = 0,
  frame_limits~ : @framing.FrameLimits? = None,
) -> ServerSession {
  let limits = match frame_limits {
    Some(l) => l
    None => self.frame_limits
  }
  {
    server: self,
    stateful,
    established_remote: None,
    chunk_size,
    frame_limits: limits,
  }
}

///|
fn frame_bytes(payload : Bytes, chunk_size : Int32) -> Bytes raise IpcError {
  if chunk_size > 0 {
    @framing.encode_frame_chunked(payload, chunk_size) catch {
      e => raise FramingFailure(e)
    }
  } else {
    @framing.encode_frame(payload)
  }
}

///|
fn dispatch_call(
  server : RpcServer,
  resp_enc : @codec.Encoder,
  req : CallRequest,
  client_protocol_name : String,
) -> Bool raise IpcError {
  if req.message_name.length() == 0 {
    // Ping: empty response body
    return true
  }
  server.stats.calls_total += 1L
  match server.local_protocol.get_message(req.message_name) {
    None => {
      let msg_text = "unknown message: \{req.message_name}"
      server.stats.calls_system_error += 1L
      let ctx : RpcContext = {
        message_name: req.message_name,
        request_meta: req.meta,
        response_meta: Map([]),
        client_protocol_name,
        server_protocol_name: server.local_protocol.fullname,
        one_way: false,
      }
      for ic in server.interceptors {
        match ic.on_error {
          Some(f) => f(ctx, msg_text)
          None => ()
        }
      }
      encode_system_error_response_into(resp_enc, ctx.response_meta, msg_text)
      true
    }
    Some(msg) => {
      let ctx : RpcContext = {
        message_name: req.message_name,
        request_meta: req.meta,
        response_meta: Map([]),
        client_protocol_name,
        server_protocol_name: server.local_protocol.fullname,
        one_way: msg.one_way,
      }
      // Run before_call interceptors
      for ic in server.interceptors {
        match ic.before_call {
          Some(f) =>
            match f(ctx) {
              Some(reject_reason) => {
                server.stats.calls_system_error += 1L
                for eic in server.interceptors {
                  match eic.on_error {
                    Some(ef) => ef(ctx, reject_reason)
                    None => ()
                  }
                }
                if msg.one_way {
                  return false
                }
                encode_system_error_response_into(
                  resp_enc,
                  ctx.response_meta,
                  reject_reason,
                )
                return true
              }
              None => ()
            }
          None => ()
        }
      }
      match server.handlers.get(req.message_name) {
        None => {
          let err_text = "unhandled message: \{req.message_name}"
          server.stats.calls_system_error += 1L
          for ic in server.interceptors {
            match ic.on_error {
              Some(f) => f(ctx, err_text)
              None => ()
            }
          }
          if msg.one_way {
            false
          } else {
            encode_system_error_response_into(
              resp_enc,
              ctx.response_meta,
              err_text,
            )
            true
          }
        }
        Some(handler) => {
          let (outcome, handler_meta) = handler(req.params, ctx.request_meta)
          for k, v in handler_meta {
            ctx.response_meta[k] = v
          }
          for ic in server.interceptors {
            match ic.after_call {
              Some(f) => f(ctx, outcome)
              None => ()
            }
          }
          if msg.one_way {
            server.stats.one_way_calls += 1L
            server.stats.calls_succeeded += 1L
            return false
          }
          match outcome {
            Success(datum) => {
              server.stats.calls_succeeded += 1L
              encode_call_response_into(resp_enc, server.local_protocol, msg, {
                meta: ctx.response_meta,
                is_error: false,
                payload: datum,
              })
            }
            AppError(declared_idx, err_datum) =>
              if declared_idx < 0 ||
                declared_idx >= msg.declared_errors.length() {
                let err_text = "declared error index \{declared_idx} out of bounds"
                server.stats.calls_system_error += 1L
                for ic in server.interceptors {
                  match ic.on_error {
                    Some(f) => f(ctx, err_text)
                    None => ()
                  }
                }
                encode_system_error_response_into(
                  resp_enc,
                  ctx.response_meta,
                  err_text,
                )
              } else {
                server.stats.calls_app_error += 1L
                for ic in server.interceptors {
                  match ic.on_error {
                    Some(f) => f(ctx, "application error #\{declared_idx}")
                    None => ()
                  }
                }
                encode_call_response_into(
                  resp_enc,
                  server.local_protocol,
                  msg,
                  {
                    meta: ctx.response_meta,
                    is_error: true,
                    payload: @schema.Datum::Union(declared_idx + 1, err_datum),
                  },
                )
              }
            SystemError(text) => {
              server.stats.calls_system_error += 1L
              for ic in server.interceptors {
                match ic.on_error {
                  Some(f) => f(ctx, text)
                  None => ()
                }
              }
              encode_system_error_response_into(
                resp_enc,
                ctx.response_meta,
                text,
              )
            }
          }
          true
        }
      }
    }
  }
}

///|
/// Processes one framed Avro IPC request and returns Some(framed_response),
/// or None when a one-way message is received on an already-established
/// stateful connection (where the specification forbids sending any response).
pub fn ServerSession::handle_framed(
  self : ServerSession,
  framed_request : Bytes,
) -> Bytes? raise IpcError {
  let payload = @framing.decode_frame_with_limits(
    framed_request,
    self.frame_limits,
  ) catch {
    e => raise FramingFailure(e)
  }
  let dec = @codec.Decoder::new(payload)
  if self.stateful {
    match self.established_remote {
      Some(remote_proto) => {
        let resp_enc = @codec.Encoder::new()
        let req_res = Ok(
          decode_call_request_from(
            dec,
            remote_proto,
            self.server.local_protocol,
          ),
        ) catch {
          e => Err(e)
        }
        match req_res {
          Err(UnknownMessage(name)) => {
            encode_system_error_response_into(
              resp_enc,
              Map([]),
              "unknown message: \{name}",
            )
            return Some(frame_bytes(resp_enc.to_bytes(), self.chunk_size))
          }
          Err(e) => raise e
          Ok(req) => {
            if req.message_name.length() == 0 {
              return Some(frame_bytes(b"", self.chunk_size))
            }
            let send_resp = dispatch_call(
              self.server,
              resp_enc,
              req,
              remote_proto.fullname,
            )
            if !send_resp {
              return None
            }
            return Some(frame_bytes(resp_enc.to_bytes(), self.chunk_size))
          }
        }
      }
      None => ()
    }
  }
  // Handshake path (stateless or initial stateful message)
  let hs_req = decode_handshake_request_from(dec)
  let remote_proto_opt : @protocol.Protocol? = match
    self.server.remote_cache.get(hs_req.client_hash) {
    Some(p) => Some(p)
    None =>
      match hs_req.client_protocol {
        Some(cp_text) => {
          let parsed = @protocol.parse_protocol(cp_text) catch {
            e => raise ProtocolFailure(e)
          }
          self.server.remote_cache.put(parsed)
          self.server.remote_cache.put_with_hash(hs_req.client_hash, parsed)
          Some(parsed)
        }
        None => None
      }
  }
  let server_hash_matches = hs_req.server_hash == self.server.local_protocol.md5
  let resp_enc = @codec.Encoder::new()
  match remote_proto_opt {
    None => {
      let hs_resp : HandshakeResponse = {
        match_status: HandshakeMatch::NoMatch,
        server_protocol: if server_hash_matches {
          None
        } else {
          Some(self.server.local_protocol.to_json_string())
        },
        server_hash: if server_hash_matches {
          None
        } else {
          Some(self.server.local_protocol.md5)
        },
        meta: None,
      }
      self.server.stats.handshakes_none += 1L
      encode_handshake_response_into(resp_enc, hs_resp)
      Some(frame_bytes(resp_enc.to_bytes(), self.chunk_size))
    }
    Some(remote_proto) => {
      if server_hash_matches {
        self.server.stats.handshakes_both += 1L
      } else {
        self.server.stats.handshakes_client += 1L
      }
      let hs_resp : HandshakeResponse = if server_hash_matches {
        {
          match_status: HandshakeMatch::Both,
          server_protocol: None,
          server_hash: None,
          meta: None,
        }
      } else {
        {
          match_status: HandshakeMatch::Client,
          server_protocol: Some(self.server.local_protocol.to_json_string()),
          server_hash: Some(self.server.local_protocol.md5),
          meta: None,
        }
      }
      encode_handshake_response_into(resp_enc, hs_resp)
      if self.stateful {
        self.established_remote = Some(remote_proto)
      }
      let req_res = Ok(
        decode_call_request_from(dec, remote_proto, self.server.local_protocol),
      ) catch {
        e => Err(e)
      }
      match req_res {
        Err(UnknownMessage(name)) => {
          encode_system_error_response_into(
            resp_enc,
            Map([]),
            "unknown message: \{name}",
          )
          Some(frame_bytes(resp_enc.to_bytes(), self.chunk_size))
        }
        Err(e) => raise e
        Ok(req) => {
          ignore(
            dispatch_call(self.server, resp_enc, req, remote_proto.fullname),
          )
          Some(frame_bytes(resp_enc.to_bytes(), self.chunk_size))
        }
      }
    }
  }
}

///|
/// Result of processing a response frame: the call completed, possibly without a response payload,
/// or the request must be resent with the full client protocol.
#derive(Eq, Debug)
pub(all) enum ClientStep {
  Completed(CallResponse?)
  RetryWithProtocol
}

///|
/// Transport-independent client state tracking handshakes, the remote protocol,
/// interceptors, limits, and metrics across RPC calls.
pub struct ClientSession {
  local_protocol : @protocol.Protocol
  stateful : Bool
  mut handshake_done : Bool
  mut remote_protocol : @protocol.Protocol?
  mut remote_hash : Bytes?
  chunk_size : Int32
  frame_limits : @framing.FrameLimits
  max_handshake_retries : Int32
  interceptors : Array[ClientInterceptor]
  stats : SessionMetrics
}

///|
/// Creates a client session. By default every call includes a handshake; with `stateful=true`,
/// subsequent calls omit it after a successful handshake.
/// A positive `chunk_size` splits outgoing payloads, and `max_handshake_retries` limits
/// automatic retries by `call_with` (negative values are treated as zero).
pub fn ClientSession::new(
  local_protocol : @protocol.Protocol,
  stateful~ : Bool = false,
  chunk_size~ : Int32 = 0,
  frame_limits~ : @framing.FrameLimits = @framing.FrameLimits::default(),
  max_handshake_retries~ : Int32 = 1,
) -> ClientSession {
  {
    local_protocol,
    stateful,
    handshake_done: false,
    remote_protocol: None,
    remote_hash: None,
    chunk_size,
    frame_limits,
    max_handshake_retries: if max_handshake_retries < 0 {
      0
    } else {
      max_handshake_retries
    },
    interceptors: [],
    stats: SessionMetrics::new(),
  }
}

///|
/// Attaches a client-side RPC interceptor for metadata injection and response observation.
pub fn ClientSession::add_interceptor(
  self : ClientSession,
  interceptor : ClientInterceptor,
) -> Unit {
  self.interceptors.push(interceptor)
}

///|
/// Returns a snapshot of this client session's cumulative RPC and handshake metrics.
pub fn ClientSession::metrics(self : ClientSession) -> SessionMetrics {
  self.stats.snapshot()
}

///|
/// Returns the server protocol if a handshake response has provided its full definition.
pub fn ClientSession::remote_protocol(
  self : ClientSession,
) -> @protocol.Protocol? {
  self.remote_protocol
}

///|
/// Returns whether a stateful handshake has completed. Stateless sessions keep this flag false.
pub fn ClientSession::is_handshake_done(self : ClientSession) -> Bool {
  self.handshake_done
}

///|
/// Returns whether `message_name` is a declared one-way message that can be sent
/// without expecting a response because this stateful session has completed its handshake.
pub fn ClientSession::is_stateful_one_way_ready(
  self : ClientSession,
  message_name : String,
) -> Bool {
  if !self.stateful || !self.handshake_done || message_name.length() == 0 {
    return false
  }
  match self.local_protocol.get_message(message_name) {
    Some(m) => m.one_way
    None => false
  }
}

///|
/// Builds a framed request, adding a handshake unless this is an established stateful session.
/// Set `include_client_protocol` to include the full client protocol in that handshake.
/// Interceptors are run by `call_with`, not by this method.
pub fn ClientSession::build_request_frame(
  self : ClientSession,
  message_name : String,
  params : Map[String, @schema.Datum],
  meta~ : Map[String, Bytes] = Map([]),
  include_client_protocol~ : Bool = false,
) -> Bytes raise IpcError {
  let enc = @codec.Encoder::new()
  let needs_handshake = !self.stateful || !self.handshake_done
  if needs_handshake {
    let target_server_hash = match self.remote_hash {
      Some(h) => h
      None => self.local_protocol.md5
    }
    let hs : HandshakeRequest = {
      client_hash: self.local_protocol.md5,
      client_protocol: if include_client_protocol {
        Some(self.local_protocol.to_json_string())
      } else {
        None
      },
      server_hash: target_server_hash,
      meta: None,
    }
    encode_handshake_request_into(enc, hs)
  }
  encode_call_request_into(enc, self.local_protocol, {
    meta,
    message_name,
    params,
  })
  frame_bytes(enc.to_bytes(), self.chunk_size)
}

///|
/// Decodes a framed response within the session's limits and updates handshake state.
/// Returns `RetryWithProtocol` if the server reports that it does not know the client protocol;
/// completed pings and one-way messages yield `Completed(None)`.
pub fn ClientSession::process_response_frame(
  self : ClientSession,
  message_name : String,
  framed_response : Bytes,
) -> ClientStep raise IpcError {
  let payload = @framing.decode_frame_with_limits(
    framed_response,
    self.frame_limits,
  ) catch {
    e => raise FramingFailure(e)
  }
  let dec = @codec.Decoder::new(payload)
  let expects_handshake = !self.stateful || !self.handshake_done
  if expects_handshake {
    let hs_resp = decode_handshake_response_from(dec)
    match hs_resp.server_hash {
      Some(sh) => if sh.length() != 16 { raise InvalidHashLength(sh.length()) }
      None => ()
    }
    if hs_resp.match_status == HandshakeMatch::Client {
      match (hs_resp.server_protocol, hs_resp.server_hash) {
        (Some(_), Some(_)) => ()
        _ =>
          raise HandshakeFailed(
            "CLIENT handshake response must include both serverProtocol and serverHash",
          )
      }
    }
    match (hs_resp.server_protocol, hs_resp.server_hash) {
      (Some(sp_text), Some(sh)) => {
        let parsed = @protocol.parse_protocol(sp_text) catch {
          e => raise ProtocolFailure(e)
        }
        self.remote_protocol = Some(parsed)
        self.remote_hash = Some(sh)
      }
      (Some(sp_text), None) => {
        let parsed = @protocol.parse_protocol(sp_text) catch {
          e => raise ProtocolFailure(e)
        }
        self.remote_protocol = Some(parsed)
        self.remote_hash = Some(parsed.md5)
      }
      (None, Some(sh)) => self.remote_hash = Some(sh)
      (None, None) => ()
    }
    match hs_resp.match_status {
      HandshakeMatch::NoMatch => return RetryWithProtocol
      HandshakeMatch::Both | HandshakeMatch::Client =>
        if self.stateful {
          self.handshake_done = true
        }
    }
  }
  // Empty message name (ping) returns empty response
  if message_name.length() == 0 {
    return Completed(None)
  }
  let reader_msg = match self.local_protocol.get_message(message_name) {
    Some(m) => m
    None => raise UnknownMessage(message_name)
  }
  if reader_msg.one_way {
    return Completed(None)
  }
  let writer_proto = match self.remote_protocol {
    Some(rp) => rp
    None => self.local_protocol
  }
  let writer_msg = match writer_proto.get_message(message_name) {
    Some(m) => m
    None => {
      // Server may have returned a system error for a message unknown to server
      let meta = decode_meta_from(dec)
      let flag = dec.read_byte() catch {
        _ => raise CodecFailure("missing error flag byte")
      }
      if flag != b'\x01' {
        raise UnknownMessage(message_name)
      }
      let idx = dec.read_long() catch {
        _ => raise CodecFailure("missing error union index")
      }
      if idx != 0L {
        raise UnknownMessage(message_name)
      }
      let err_text = dec.read_string() catch {
        _ => raise CodecFailure("missing system error string")
      }
      return Completed(
        Some({
          meta,
          is_error: true,
          payload: @schema.Datum::Union(0, @schema.Datum::String(err_text)),
        }),
      )
    }
  }
  let resp = decode_call_response_from(
    dec,
    writer_proto,
    self.local_protocol,
    writer_msg,
    reader_msg,
  )
  dec.ensure_eof() catch {
    _ => raise CodecFailure("trailing bytes after call response")
  }
  Completed(Some(resp))
}

///|
/// Performs an RPC call through a synchronous transport callback, running client interceptors
/// and updating metrics. If the server does not recognize the client protocol, retries with
/// the full protocol up to the configured limit. Returns `None` for pings and completed one-way calls.
pub fn ClientSession::call_with(
  self : ClientSession,
  message_name : String,
  params : Map[String, @schema.Datum],
  transport : (Bytes) -> Bytes? raise IpcError,
  meta~ : Map[String, Bytes] = Map([]),
) -> CallResponse? raise IpcError {
  // Clone meta so interceptors can inject headers without mutating caller map
  let effective_meta : Map[String, Bytes] = Map([])
  for k, v in meta {
    effective_meta[k] = v
  }
  for ic in self.interceptors {
    match ic.before_send {
      Some(f) => f(message_name, effective_meta)
      None => ()
    }
  }
  if message_name.length() > 0 {
    self.stats.calls_total += 1L
  }
  if self.is_stateful_one_way_ready(message_name) {
    let req_frame = self.build_request_frame(
      message_name,
      params,
      meta=effective_meta,
    )
    let resp_opt = transport(req_frame)
    match resp_opt {
      None => {
        self.stats.one_way_calls += 1L
        self.stats.calls_succeeded += 1L
        for ic in self.interceptors {
          match ic.after_receive {
            Some(f) => f(message_name, None)
            None => ()
          }
        }
        return None
      }
      Some(_) =>
        raise HandshakeFailed(
          "unexpected response received for stateful one-way message",
        )
    }
  }
  let mut attempt = 0
  let mut include_proto = false
  while true {
    let req_frame = self.build_request_frame(
      message_name,
      params,
      meta=effective_meta,
      include_client_protocol=include_proto,
    )
    let resp_bytes = match transport(req_frame) {
      Some(b) => b
      None =>
        raise HandshakeFailed(
          if attempt == 0 {
            "transport returned no response"
          } else {
            "transport returned no response on retry"
          },
        )
    }
    match self.process_response_frame(message_name, resp_bytes) {
      Completed(r) => {
        if message_name.length() > 0 {
          match r {
            None => {
              self.stats.one_way_calls += 1L
              self.stats.calls_succeeded += 1L
            }
            Some(cr) =>
              if cr.is_error {
                self.stats.calls_app_error += 1L
              } else {
                self.stats.calls_succeeded += 1L
              }
          }
        }
        for ic in self.interceptors {
          match ic.after_receive {
            Some(f) => f(message_name, r)
            None => ()
          }
        }
        return r
      }
      RetryWithProtocol => {
        self.stats.handshakes_none += 1L
        if attempt >= self.max_handshake_retries {
          raise HandshakeFailed(
            "server returned NONE after \{attempt} handshake retry attempt(s) (max \{self.max_handshake_retries})",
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
/// Sends a ping, encoded as an empty message name, through the supplied transport callback.
pub fn ClientSession::ping_with(
  self : ClientSession,
  transport : (Bytes) -> Bytes? raise IpcError,
) -> Unit raise IpcError {
  ignore(self.call_with("", Map([]), transport))
}
