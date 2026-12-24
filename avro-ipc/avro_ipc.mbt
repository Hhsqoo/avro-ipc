///|
/// Parses an Avro .avpr protocol declaration JSON string.
pub fn parse_protocol(
  text : String,
) -> @protocol.Protocol raise @protocol.ProtocolError {
  @protocol.parse_protocol(text)
}

///|
/// Parses an Avro schema JSON string.
pub fn parse_schema(text : String) -> @schema.Schema raise @schema.SchemaError {
  @schema.parse_schema(text)
}

///|
/// Creates an I/O-agnostic Avro RPC server for the given protocol.
pub fn new_server(local_protocol : @protocol.Protocol) -> @ipc.RpcServer {
  @ipc.RpcServer::new(local_protocol)
}

///|
/// Creates an I/O-agnostic Avro RPC client session for the given protocol.
pub fn new_client_session(
  local_protocol : @protocol.Protocol,
  stateful~ : Bool = false,
  chunk_size~ : Int32 = 0,
) -> @ipc.ClientSession {
  @ipc.ClientSession::new(local_protocol, stateful~, chunk_size~)
}

///|
/// Frames a raw Avro IPC message payload using 4-byte big-endian length prefixes.
pub fn encode_frame(payload : Bytes) -> Bytes {
  @framing.encode_frame(payload)
}

///|
/// Decodes a 4-byte big-endian framed Avro IPC message payload.
pub fn decode_frame(data : Bytes) -> Bytes raise @framing.FramingError {
  @framing.decode_frame(data)
}

///|
/// Computes the 16-byte RFC 1321 MD5 hash of a UTF-8 string.
pub fn md5_string(text : String) -> Bytes {
  @codec.md5_string(text)
}
