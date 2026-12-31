///|
/// An Avro RPC request with binary metadata, a message name, and parameters keyed by field name.
/// An empty message name denotes a ping.
#derive(Eq, Debug)
pub(all) struct CallRequest {
  meta : Map[String, Bytes]
  message_name : String
  params : Map[String, @schema.Datum]
}

///|
/// An Avro RPC response containing metadata and either a success value or,
/// when `is_error` is true, an error union value.
#derive(Eq, Debug)
pub(all) struct CallResponse {
  meta : Map[String, Bytes]
  is_error : Bool
  payload : @schema.Datum
}

///|
/// Appends RPC metadata to `enc` as an Avro map from strings to bytes.
pub fn encode_meta_into(
  enc : @codec.Encoder,
  meta : Map[String, Bytes],
) -> Unit raise IpcError {
  let dm : Map[String, @schema.Datum] = Map([])
  for k, v in meta {
    dm[k] = @schema.Datum::Bytes(v)
  }
  @schema.encode_datum_into(
    enc,
    @schema.Schema::Map(@schema.Schema::Bytes),
    @schema.Datum::Map(dm),
  ) catch {
    e => raise SchemaFailure(e)
  }
}

///|
/// Reads an Avro metadata map from the current decoder position.
pub fn decode_meta_from(
  dec : @codec.Decoder,
) -> Map[String, Bytes] raise IpcError {
  let d = @schema.decode_datum_from(
    dec,
    @schema.Schema::Map(@schema.Schema::Bytes),
  ) catch {
    e => raise SchemaFailure(e)
  }
  match d {
    @schema.Datum::Map(dm) => {
      let out : Map[String, Bytes] = Map([])
      for k, v in dm {
        match v {
          @schema.Datum::Bytes(b) => out[k] = b
          _ => raise CodecFailure("metadata value is not bytes")
        }
      }
      out
    }
    _ => raise CodecFailure("expected metadata map")
  }
}

///|
/// Appends an RPC request to `enc`, encoding parameters in the order declared by the protocol.
/// A ping with an empty message name writes only metadata and the empty name.
pub fn encode_call_request_into(
  enc : @codec.Encoder,
  proto : @protocol.Protocol,
  req : CallRequest,
) -> Unit raise IpcError {
  encode_meta_into(enc, req.meta)
  enc.write_string(req.message_name)
  if req.message_name.length() == 0 {
    // Empty message name is a ping; no parameters are written.
    return
  }
  let msg = match proto.get_message(req.message_name) {
    Some(m) => m
    None => raise UnknownMessage(req.message_name)
  }
  for f in msg.request {
    match req.params.get(f.name) {
      Some(v) =>
        @schema.encode_datum_into(
          enc,
          f.schema,
          v,
          registry=proto.type_registry,
        ) catch {
          e => raise SchemaFailure(e)
        }
      None =>
        match f.default_value {
          Some(dv) => {
            let d = @schema.json_default_to_datum(
              f.schema,
              dv,
              registry=proto.type_registry,
            ) catch {
              e => raise SchemaFailure(e)
            }
            @schema.encode_datum_into(
              enc,
              f.schema,
              d,
              registry=proto.type_registry,
            ) catch {
              e => raise SchemaFailure(e)
            }
          }
          None =>
            raise SchemaFailure(
              @schema.EncodeError("missing request parameter: \{f.name}"),
            )
        }
    }
  }
}

///|
/// Reads an RPC request written with `writer_proto` and resolves its parameters against `reader_proto`,
/// without requiring the input to end after the request.
pub fn decode_call_request_from(
  dec : @codec.Decoder,
  writer_proto : @protocol.Protocol,
  reader_proto : @protocol.Protocol,
) -> CallRequest raise IpcError {
  let meta = decode_meta_from(dec)
  let message_name = dec.read_string() catch {
    _ => raise CodecFailure("failed to read message name")
  }
  if message_name.length() == 0 {
    // Spec: empty message name is ping; server ignores parameters.
    return { meta, message_name: "", params: Map([]), }
  }
  let writer_msg = match writer_proto.get_message(message_name) {
    Some(m) => m
    None => raise UnknownMessage(message_name)
  }
  let reader_msg = match reader_proto.get_message(message_name) {
    Some(m) => m
    None => raise UnknownMessage(message_name)
  }
  let params = @schema.decode_resolved_fields_from(
    dec,
    writer_msg.request,
    reader_msg.request,
    writer_registry=writer_proto.type_registry,
    reader_registry=reader_proto.type_registry,
  ) catch {
    e => raise SchemaFailure(e)
  }
  { meta, message_name, params, }
}

///|
/// Appends an RPC response to `enc`, using the message's response schema for success
/// or its effective error union for an error.
pub fn encode_call_response_into(
  enc : @codec.Encoder,
  proto : @protocol.Protocol,
  msg : @protocol.Message,
  resp : CallResponse,
) -> Unit raise IpcError {
  encode_meta_into(enc, resp.meta)
  enc.write_bool(resp.is_error)
  let target_schema = if resp.is_error {
    msg.effective_errors
  } else {
    msg.response
  }
  @schema.encode_datum_into(
    enc,
    target_schema,
    resp.payload,
    registry=proto.type_registry,
  ) catch {
    e => raise SchemaFailure(e)
  }
}

///|
/// Appends an error response whose payload is a system-error string, encoded as branch zero
/// of the Avro error union.
pub fn encode_system_error_response_into(
  enc : @codec.Encoder,
  meta : Map[String, Bytes],
  error_text : String,
) -> Unit raise IpcError {
  encode_meta_into(enc, meta)
  enc.write_bool(true)
  // Index 0 in every effective error union is "string" (system error).
  enc.write_long(0L)
  enc.write_string(error_text)
}

///|
/// Reads an RPC response and resolves its success value or error from the writer's message
/// to the reader's message, rejecting any error flag other than `0x00` or `0x01`.
pub fn decode_call_response_from(
  dec : @codec.Decoder,
  writer_proto : @protocol.Protocol,
  reader_proto : @protocol.Protocol,
  writer_msg : @protocol.Message,
  reader_msg : @protocol.Message,
) -> CallResponse raise IpcError {
  let meta = decode_meta_from(dec)
  let flag_byte = dec.read_byte() catch {
    _ => raise CodecFailure("missing response error flag byte")
  }
  let is_error = if flag_byte == b'\x00' {
    false
  } else if flag_byte == b'\x01' {
    true
  } else {
    raise InvalidErrorFlag(flag_byte)
  }
  let payload = if is_error {
    @schema.decode_resolved_from(
      dec,
      writer_msg.effective_errors,
      reader_msg.effective_errors,
      writer_registry=writer_proto.type_registry,
      reader_registry=reader_proto.type_registry,
    ) catch {
      e => raise SchemaFailure(e)
    }
  } else {
    @schema.decode_resolved_from(
      dec,
      writer_msg.response,
      reader_msg.response,
      writer_registry=writer_proto.type_registry,
      reader_registry=reader_proto.type_registry,
    ) catch {
      e => raise SchemaFailure(e)
    }
  }
  { meta, is_error, payload, }
}
