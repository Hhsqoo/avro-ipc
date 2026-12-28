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
/// Converts an Avro schema to its Apache Avro 1.12.0 Parsing Canonical Form JSON string.
pub fn to_canonical_json(
  schema : @schema.Schema,
  registry~ : Map[String, @schema.Schema] = Map([]),
) -> String {
  @schema.to_canonical_json(schema, registry~)
}

///|
/// Computes the 64-bit CRC-64-AVRO Rabin fingerprint of an Avro schema.
pub fn fingerprint_crc64(
  schema : @schema.Schema,
  registry~ : Map[String, @schema.Schema] = Map([]),
) -> UInt64 {
  @schema.fingerprint_crc64(schema, registry~)
}

///|
/// Encodes a datum in Apache Avro 1.12.0 Single-Object Encoding ([0xC3, 0x01] + CRC64 + datum).
pub fn encode_single_object(
  schema : @schema.Schema,
  datum : @schema.Datum,
  registry~ : Map[String, @schema.Schema] = Map([]),
) -> Bytes raise @schema.SchemaError {
  @schema.encode_single_object(schema, datum, registry~)
}

///|
/// Decodes an Apache Avro 1.12.0 Single-Object Encoded payload.
pub fn decode_single_object(
  data : Bytes,
  resolve_schema : (UInt64) -> @schema.Schema?,
  registry~ : Map[String, @schema.Schema] = Map([]),
) -> (UInt64, @schema.Datum) raise @schema.SchemaError {
  @schema.decode_single_object(data, resolve_schema, registry~)
}

///|
/// Checks reader/writer Avro schema compatibility per Avro 1.12.0 resolution rules.
pub fn check_schema_compatibility(
  writer : @schema.Schema,
  reader : @schema.Schema,
) -> Array[@protocol.CompatibilityIssue] {
  @protocol.check_schema_compatibility(writer, reader)
}

///|
/// Checks client/server Avro RPC protocol compatibility.
pub fn check_protocol_compatibility(
  client : @protocol.Protocol,
  server : @protocol.Protocol,
) -> Array[@protocol.CompatibilityIssue] {
  @protocol.check_protocol_compatibility(client, server)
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

///|
/// Computes the Apache Avro 1.12.0 CRC-64-AVRO Rabin fingerprint of raw bytes.
pub fn crc64_avro(data : Bytes) -> UInt64 {
  @codec.crc64_avro(data)
}

///|
/// Computes the 32-byte FIPS 180-4 SHA-256 digest of raw bytes.
pub fn sha256(data : Bytes) -> Bytes {
  @codec.sha256(data)
}
