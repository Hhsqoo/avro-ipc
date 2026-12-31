///|
/// Errors produced by Avro IPC handshakes, message encoding and decoding, framing, and request handling.
#derive(Eq, Debug)
pub(all) suberror IpcError {
  InvalidHashLength(Int32)
  InvalidErrorFlag(Byte)
  UnknownMessage(String)
  HandshakeFailed(String)
  FramingFailure(@framing.FramingError)
  ProtocolFailure(@protocol.ProtocolError)
  SchemaFailure(@schema.SchemaError)
  CodecFailure(String)
  HandlerError(String)
}

///|
/// Result of an Avro IPC handshake: `Both` means the client and server protocol hashes agree,
/// `Client` means the handshake succeeded but the server returned its different protocol,
/// and `NoMatch` means the server does not recognize the client protocol.
#derive(Eq, Debug)
pub(all) enum HandshakeMatch {
  Both
  Client
  NoMatch
}

///|
/// Client handshake data containing the client's protocol hash, an optional full client protocol,
/// the server protocol hash known or anticipated by the client, and optional metadata.
#derive(Eq, Debug)
pub(all) struct HandshakeRequest {
  client_hash : Bytes
  client_protocol : String?
  server_hash : Bytes
  meta : Map[String, Bytes]?
}

///|
/// Server handshake response containing the match status, an optional server protocol and hash,
/// and optional metadata.
#derive(Eq, Debug)
pub(all) struct HandshakeResponse {
  match_status : HandshakeMatch
  server_protocol : String?
  server_hash : Bytes?
  meta : Map[String, Bytes]?
}

///|
/// Returns the Avro record schema for `org.apache.avro.ipc.HandshakeRequest`.
pub fn handshake_request_schema() -> @schema.Schema {
  let md5_schema = @schema.Schema::Fixed({
    name: "MD5",
    ns: Some("org.apache.avro.ipc"),
    fullname: "org.apache.avro.ipc.MD5",
    doc: None,
    aliases: [],
    size: 16,
  })
  @schema.Schema::Record({
    name: "HandshakeRequest",
    ns: Some("org.apache.avro.ipc"),
    fullname: "org.apache.avro.ipc.HandshakeRequest",
    doc: None,
    aliases: [],
    is_error: false,
    fields: [
      {
        name: "clientHash",
        schema: md5_schema,
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
      {
        name: "clientProtocol",
        schema: @schema.Schema::Union([
          @schema.Schema::Null,
          @schema.Schema::String,
        ]),
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
      {
        name: "serverHash",
        schema: md5_schema,
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
      {
        name: "meta",
        schema: @schema.Schema::Union([
          @schema.Schema::Null,
          @schema.Schema::Map(@schema.Schema::Bytes),
        ]),
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
    ],
  })
}

///|
/// Returns the Avro record schema for `org.apache.avro.ipc.HandshakeResponse`.
pub fn handshake_response_schema() -> @schema.Schema {
  let md5_schema = @schema.Schema::Fixed({
    name: "MD5",
    ns: Some("org.apache.avro.ipc"),
    fullname: "org.apache.avro.ipc.MD5",
    doc: None,
    aliases: [],
    size: 16,
  })
  let match_enum = @schema.Schema::Enum({
    name: "HandshakeMatch",
    ns: Some("org.apache.avro.ipc"),
    fullname: "org.apache.avro.ipc.HandshakeMatch",
    doc: None,
    aliases: [],
    symbols: ["BOTH", "CLIENT", "NONE"],
    default_symbol: None,
  })
  @schema.Schema::Record({
    name: "HandshakeResponse",
    ns: Some("org.apache.avro.ipc"),
    fullname: "org.apache.avro.ipc.HandshakeResponse",
    doc: None,
    aliases: [],
    is_error: false,
    fields: [
      {
        name: "match",
        schema: match_enum,
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
      {
        name: "serverProtocol",
        schema: @schema.Schema::Union([
          @schema.Schema::Null,
          @schema.Schema::String,
        ]),
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
      {
        name: "serverHash",
        schema: @schema.Schema::Union([@schema.Schema::Null, md5_schema]),
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
      {
        name: "meta",
        schema: @schema.Schema::Union([
          @schema.Schema::Null,
          @schema.Schema::Map(@schema.Schema::Bytes),
        ]),
        doc: None,
        default_value: None,
        order: None,
        aliases: [],
      },
    ],
  })
}

///|
fn meta_to_datum(meta : Map[String, Bytes]?) -> @schema.Datum {
  match meta {
    None => @schema.Datum::Union(0, @schema.Datum::Null)
    Some(m) => {
      let dm : Map[String, @schema.Datum] = Map([])
      for k, v in m {
        dm[k] = @schema.Datum::Bytes(v)
      }
      @schema.Datum::Union(1, @schema.Datum::Map(dm))
    }
  }
}

///|
fn datum_to_meta(d : @schema.Datum) -> Map[String, Bytes]? raise IpcError {
  match d {
    @schema.Datum::Union(0, @schema.Datum::Null) => None
    @schema.Datum::Union(1, @schema.Datum::Map(dm)) => {
      let out : Map[String, Bytes] = Map([])
      for k, v in dm {
        match v {
          @schema.Datum::Bytes(b) => out[k] = b
          _ => raise HandshakeFailed("handshake meta value is not bytes")
        }
      }
      Some(out)
    }
    _ => raise HandshakeFailed("invalid handshake meta union")
  }
}

///|
/// Appends a binary handshake request to `enc`, requiring both protocol hashes to be 16 bytes long.
pub fn encode_handshake_request_into(
  enc : @codec.Encoder,
  req : HandshakeRequest,
) -> Unit raise IpcError {
  if req.client_hash.length() != 16 {
    raise InvalidHashLength(req.client_hash.length())
  }
  if req.server_hash.length() != 16 {
    raise InvalidHashLength(req.server_hash.length())
  }
  let cp_datum = match req.client_protocol {
    None => @schema.Datum::Union(0, @schema.Datum::Null)
    Some(p) => @schema.Datum::Union(1, @schema.Datum::String(p))
  }
  let record : @schema.Datum = @schema.Datum::Record({
    "clientHash": @schema.Datum::Fixed(req.client_hash),
    "clientProtocol": cp_datum,
    "serverHash": @schema.Datum::Fixed(req.server_hash),
    "meta": meta_to_datum(req.meta),
  })
  @schema.encode_datum_into(enc, handshake_request_schema(), record) catch {
    e => raise SchemaFailure(e)
  }
}

///|
/// Reads a binary handshake request from the current decoder position, leaving any following call data unread.
pub fn decode_handshake_request_from(
  dec : @codec.Decoder,
) -> HandshakeRequest raise IpcError {
  let d = @schema.decode_datum_from(dec, handshake_request_schema()) catch {
    e => raise SchemaFailure(e)
  }
  match d {
    @schema.Datum::Record(fields) => {
      let client_hash = match fields.get("clientHash") {
        Some(@schema.Datum::Fixed(b)) => b
        _ => raise HandshakeFailed("missing clientHash")
      }
      let client_protocol = match fields.get("clientProtocol") {
        Some(@schema.Datum::Union(0, @schema.Datum::Null)) => None
        Some(@schema.Datum::Union(1, @schema.Datum::String(s))) => Some(s)
        _ => raise HandshakeFailed("invalid clientProtocol")
      }
      let server_hash = match fields.get("serverHash") {
        Some(@schema.Datum::Fixed(b)) => b
        _ => raise HandshakeFailed("missing serverHash")
      }
      let meta = match fields.get("meta") {
        Some(md) => datum_to_meta(md)
        None => None
      }
      { client_hash, client_protocol, server_hash, meta, }
    }
    _ => raise HandshakeFailed("expected HandshakeRequest record")
  }
}

///|
/// Appends a binary handshake response to `enc`; a supplied server hash must be 16 bytes long.
pub fn encode_handshake_response_into(
  enc : @codec.Encoder,
  resp : HandshakeResponse,
) -> Unit raise IpcError {
  let match_sym = match resp.match_status {
    Both => "BOTH"
    Client => "CLIENT"
    NoMatch => "NONE"
  }
  let sp_datum = match resp.server_protocol {
    None => @schema.Datum::Union(0, @schema.Datum::Null)
    Some(p) => @schema.Datum::Union(1, @schema.Datum::String(p))
  }
  let sh_datum = match resp.server_hash {
    None => @schema.Datum::Union(0, @schema.Datum::Null)
    Some(h) => {
      if h.length() != 16 {
        raise InvalidHashLength(h.length())
      }
      @schema.Datum::Union(1, @schema.Datum::Fixed(h))
    }
  }
  let record : @schema.Datum = @schema.Datum::Record({
    "match": @schema.Datum::Enum(match_sym),
    "serverProtocol": sp_datum,
    "serverHash": sh_datum,
    "meta": meta_to_datum(resp.meta),
  })
  @schema.encode_datum_into(enc, handshake_response_schema(), record) catch {
    e => raise SchemaFailure(e)
  }
}

///|
/// Reads a binary handshake response from the current decoder position, leaving any following response data unread.
pub fn decode_handshake_response_from(
  dec : @codec.Decoder,
) -> HandshakeResponse raise IpcError {
  let d = @schema.decode_datum_from(dec, handshake_response_schema()) catch {
    e => raise SchemaFailure(e)
  }
  match d {
    @schema.Datum::Record(fields) => {
      let match_status = match fields.get("match") {
        Some(@schema.Datum::Enum("BOTH")) => HandshakeMatch::Both
        Some(@schema.Datum::Enum("CLIENT")) => HandshakeMatch::Client
        Some(@schema.Datum::Enum("NONE")) => HandshakeMatch::NoMatch
        _ => raise HandshakeFailed("invalid match enum")
      }
      let server_protocol = match fields.get("serverProtocol") {
        Some(@schema.Datum::Union(0, @schema.Datum::Null)) => None
        Some(@schema.Datum::Union(1, @schema.Datum::String(s))) => Some(s)
        _ => raise HandshakeFailed("invalid serverProtocol")
      }
      let server_hash = match fields.get("serverHash") {
        Some(@schema.Datum::Union(0, @schema.Datum::Null)) => None
        Some(@schema.Datum::Union(1, @schema.Datum::Fixed(h))) => Some(h)
        _ => raise HandshakeFailed("invalid serverHash")
      }
      let meta = match fields.get("meta") {
        Some(md) => datum_to_meta(md)
        None => None
      }
      { match_status, server_protocol, server_hash, meta, }
    }
    _ => raise HandshakeFailed("expected HandshakeResponse record")
  }
}
