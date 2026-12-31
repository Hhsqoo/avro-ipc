///|
/// Stateless HTTP POST (Content-Type: avro/binary) Avro RPC client with automatic handshake negotiation.
pub struct AvroHttpClient {
  url : String
  session : @ipc.ClientSession
}

///|
/// Creates a stateless HTTP RPC client for the given endpoint URL.
/// A positive `chunk_size` splits request payloads, and `limits` constrains incoming response frames.
pub fn AvroHttpClient::new(
  url : String,
  local_protocol : @protocol.Protocol,
  chunk_size~ : Int32 = 0,
  limits~ : @framing.FrameLimits = @framing.FrameLimits::default(),
  max_handshake_retries~ : Int32 = 1,
) -> AvroHttpClient {
  {
    url,
    session: @ipc.ClientSession::new(
      local_protocol,
      stateful=false,
      chunk_size~,
      frame_limits=limits,
      max_handshake_retries~,
    ),
  }
}

///|
/// Attaches a client-side RPC interceptor to the underlying ClientSession.
pub fn AvroHttpClient::add_interceptor(
  self : AvroHttpClient,
  interceptor : @ipc.ClientInterceptor,
) -> Unit {
  self.session.add_interceptor(interceptor)
}

///|
/// Returns a snapshot of this HTTP client's cumulative RPC and handshake metrics.
pub fn AvroHttpClient::metrics(self : AvroHttpClient) -> @ipc.SessionMetrics {
  self.session.metrics()
}

///|
/// Returns the server protocol if a handshake response has provided its full definition.
pub fn AvroHttpClient::remote_protocol(
  self : AvroHttpClient,
) -> @protocol.Protocol? {
  self.session.remote_protocol()
}

///|
async fn post_avro_frame(
  url : String,
  frame : Bytes,
) -> Bytes raise HttpTransportError {
  let ct_key = @ahttp.CaseInsensitiveString("Content-Type")
  let (resp, body) = @ahttp.post(
    url,
    frame,
    headers=Map([
      (ct_key, avro_content_type),
      (
        @ahttp.CaseInsensitiveString("Content-Length"),
        frame.length().to_string(),
      ),
    ]),
  ) catch {
    err => raise TransportFailure(err.to_string())
  }
  if resp.code != 200 {
    raise HttpStatus(resp.code, resp.reason)
  }
  body.binary()
}

///|
/// Invokes a remote Avro RPC message over HTTP POST, retrying once on NONE handshake.
pub async fn AvroHttpClient::call(
  self : AvroHttpClient,
  message_name : String,
  params : Map[String, @schema.Datum],
  meta~ : Map[String, Bytes] = Map([]),
) -> @ipc.CallResponse? raise HttpTransportError {
  let first_frame = self.session.build_request_frame(
    message_name,
    params,
    meta~,
    include_client_protocol=false,
  ) catch {
    e => raise IpcFailure(e)
  }
  let first_resp_bytes = post_avro_frame(self.url, first_frame)
  let step = self.session.process_response_frame(message_name, first_resp_bytes) catch {
    e => raise IpcFailure(e)
  }
  match step {
    @ipc.ClientStep::Completed(r) => r
    @ipc.ClientStep::RetryWithProtocol => {
      let retry_frame = self.session.build_request_frame(
        message_name,
        params,
        meta~,
        include_client_protocol=true,
      ) catch {
        e => raise IpcFailure(e)
      }
      let retry_resp_bytes = post_avro_frame(self.url, retry_frame)
      let step2 = self.session.process_response_frame(
        message_name, retry_resp_bytes,
      ) catch {
        e => raise IpcFailure(e)
      }
      match step2 {
        @ipc.ClientStep::Completed(r) => r
        @ipc.ClientStep::RetryWithProtocol =>
          raise IpcFailure(
            @ipc.HandshakeFailed("server returned NONE after protocol resend"),
          )
      }
    }
  }
}

///|
/// Sends an Avro ping over HTTP POST, performing the same handshake negotiation as a regular call.
pub async fn AvroHttpClient::ping(
  self : AvroHttpClient,
) -> Unit raise HttpTransportError {
  ignore(self.call("", Map([])))
}
