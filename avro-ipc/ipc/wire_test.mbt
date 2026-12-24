///|
test "handshake request and response roundtrip for BOTH, CLIENT, NONE" {
  let h1 = @codec.md5_string("proto-client")
  let h2 = @codec.md5_string("proto-server")
  let req : @ipc.HandshakeRequest = {
    client_hash: h1,
    client_protocol: Some("{\"protocol\":\"Demo\"}"),
    server_hash: h2,
    meta: Some({ "trace": b"\x01\x02" }),
  }
  let enc = @codec.Encoder::new()
  @ipc.encode_handshake_request_into(enc, req)
  let dec = @codec.Decoder::new(enc.to_bytes())
  assert_eq(@ipc.decode_handshake_request_from(dec), req)
  dec.ensure_eof() catch {
    _ => fail("unexpected trailing bytes")
  }

  for
    status in [
      @ipc.HandshakeMatch::Both,
      @ipc.HandshakeMatch::Client,
      @ipc.HandshakeMatch::NoMatch,
    ] {
    let resp : @ipc.HandshakeResponse = {
      match_status: status,
      server_protocol: if status == @ipc.HandshakeMatch::Both {
        None
      } else {
        Some("{\"protocol\":\"Server\"}")
      },
      server_hash: if status == @ipc.HandshakeMatch::Both {
        None
      } else {
        Some(h2)
      },
      meta: None,
    }
    let renc = @codec.Encoder::new()
    @ipc.encode_handshake_response_into(renc, resp)
    let rdec = @codec.Decoder::new(renc.to_bytes())
    assert_eq(@ipc.decode_handshake_response_from(rdec), resp)
    rdec.ensure_eof() catch {
      _ => fail("unexpected trailing bytes")
    }
  }
}

///|
test "call request, normal response, business error, system error, and invalid flag" {
  let proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Calc",
      #|  "types": [
      #|    {"name": "DivByZero", "type": "error", "fields": [{"name": "reason", "type": "string"}]}
      #|  ],
      #|  "messages": {
      #|    "div": {
      #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
      #|      "response": "int",
      #|      "errors": ["DivByZero"]
      #|    }
      #|  }
      #|}
    ),
  )
  let msg = proto.get_message("div").unwrap()

  // Request roundtrip
  let req : @ipc.CallRequest = {
    meta: { "id": b"r1" },
    message_name: "div",
    params: { "a": @schema.Datum::Int(10), "b": @schema.Datum::Int(2) },
  }
  let enc = @codec.Encoder::new()
  @ipc.encode_call_request_into(enc, proto, req)
  let dec = @codec.Decoder::new(enc.to_bytes())
  assert_eq(@ipc.decode_call_request_from(dec, proto, proto), req)

  // Normal response
  let ok_resp : @ipc.CallResponse = {
    meta: Map([]),
    is_error: false,
    payload: @schema.Datum::Int(5),
  }
  let oenc = @codec.Encoder::new()
  @ipc.encode_call_response_into(oenc, proto, msg, ok_resp)
  let odec = @codec.Decoder::new(oenc.to_bytes())
  assert_eq(
    @ipc.decode_call_response_from(odec, proto, proto, msg, msg),
    ok_resp,
  )

  // Declared error (union index 1)
  let err_resp : @ipc.CallResponse = {
    meta: Map([]),
    is_error: true,
    payload: @schema.Datum::Union(
      1,
      @schema.Datum::Record({ "reason": @schema.Datum::String("zero") }),
    ),
  }
  let eenc = @codec.Encoder::new()
  @ipc.encode_call_response_into(eenc, proto, msg, err_resp)
  let edec = @codec.Decoder::new(eenc.to_bytes())
  assert_eq(
    @ipc.decode_call_response_from(edec, proto, proto, msg, msg),
    err_resp,
  )

  // System error (union index 0, string)
  let senc = @codec.Encoder::new()
  @ipc.encode_system_error_response_into(senc, Map([]), "boom")
  let sdec = @codec.Decoder::new(senc.to_bytes())
  let sys_decoded = @ipc.decode_call_response_from(sdec, proto, proto, msg, msg)
  assert_eq(sys_decoded.is_error, true)
  assert_eq(
    sys_decoded.payload,
    @schema.Datum::Union(0, @schema.Datum::String("boom")),
  )

  // Invalid error flag byte 0x02 must fail
  let bad = @codec.Encoder::new()
  @ipc.encode_meta_into(bad, Map([]))
  bad.write_byte(b'\x02')
  let bdec = @codec.Decoder::new(bad.to_bytes())
  assert_true(
    (Ok(@ipc.decode_call_response_from(bdec, proto, proto, msg, msg)) catch {
      e => Err(e)
    })
    is Err(@ipc.InvalidErrorFlag(b'\x02')),
  )
}
