///|
#derive(Eq, Debug)
pub(all) struct CallRequest {
  meta : Map[String, Bytes]
  message_name : String
  params : Map[String, @schema.Datum]
}

///|
#derive(Eq, Debug)
pub(all) struct CallResponse {
  meta : Map[String, Bytes]
  is_error : Bool
  payload : @schema.Datum
}

///|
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
