///|
/// Per-call context passed to server-side RPC interceptors (aligned with Apache Avro RPCPlugin).
pub(all) struct RpcContext {
  message_name : String
  request_meta : Map[String, Bytes]
  response_meta : Map[String, Bytes]
  client_protocol_name : String
  server_protocol_name : String
  one_way : Bool
}

///|
/// Server-side RPC middleware hook invoked around message dispatch.
/// - before_call: return Some(error_message) to reject the call with a SystemError;
///   return None to continue (may inspect/mutate request_meta and response_meta).
/// - after_call: invoked after handler returns a CallOutcome (may add response_meta).
/// - on_error: invoked when a call produces an AppError, SystemError, or rejection.
pub struct ServerInterceptor {
  before_call : ((RpcContext) -> String?)?
  after_call : ((RpcContext, CallOutcome) -> Unit)?
  on_error : ((RpcContext, String) -> Unit)?
}

///|
/// Creates a server interceptor from optional hooks; omitted hooks perform no action.
/// `before_call` may return an error message to reject the call before dispatch.
pub fn ServerInterceptor::new(
  before_call~ : ((RpcContext) -> String?)? = None,
  after_call~ : ((RpcContext, CallOutcome) -> Unit)? = None,
  on_error~ : ((RpcContext, String) -> Unit)? = None,
) -> ServerInterceptor {
  { before_call, after_call, on_error, }
}

///|
/// Client-side RPC middleware hook invoked before sending a request and after receiving a response.
pub struct ClientInterceptor {
  before_send : ((String, Map[String, Bytes]) -> Unit)?
  after_receive : ((String, CallResponse?) -> Unit)?
}

///|
/// Creates a client interceptor with optional hooks for modifying request metadata before sending
/// and observing the result after the call completes.
pub fn ClientInterceptor::new(
  before_send~ : ((String, Map[String, Bytes]) -> Unit)? = None,
  after_receive~ : ((String, CallResponse?) -> Unit)? = None,
) -> ClientInterceptor {
  { before_send, after_receive, }
}

///|
/// Counters tracking RPC calls, errors, one-way deliveries, and handshake outcomes.
#derive(Eq, Debug)
pub(all) struct SessionMetrics {
  mut calls_total : Int64
  mut calls_succeeded : Int64
  mut calls_app_error : Int64
  mut calls_system_error : Int64
  mut one_way_calls : Int64
  mut handshakes_both : Int64
  mut handshakes_client : Int64
  mut handshakes_none : Int64
}

///|
/// Creates a set of session metrics with every counter initialized to zero.
pub fn SessionMetrics::new() -> SessionMetrics {
  {
    calls_total: 0L,
    calls_succeeded: 0L,
    calls_app_error: 0L,
    calls_system_error: 0L,
    one_way_calls: 0L,
    handshakes_both: 0L,
    handshakes_client: 0L,
    handshakes_none: 0L,
  }
}

///|
/// Returns an independent copy of the current metric values.
pub fn SessionMetrics::snapshot(self : SessionMetrics) -> SessionMetrics {
  {
    calls_total: self.calls_total,
    calls_succeeded: self.calls_succeeded,
    calls_app_error: self.calls_app_error,
    calls_system_error: self.calls_system_error,
    one_way_calls: self.one_way_calls,
    handshakes_both: self.handshakes_both,
    handshakes_client: self.handshakes_client,
    handshakes_none: self.handshakes_none,
  }
}
