///|
test "root facade parse_schema, canonical form, and crc64 fingerprint" {
  let s = @avro_ipc.parse_schema(
    "{\"type\":\"record\",\"name\":\"Item\",\"doc\":\"ignored\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}",
  )
  let canon = @avro_ipc.to_canonical_json(s)
  assert_eq(
    canon, "{\"name\":\"Item\",\"type\":\"record\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}",
  )
  assert_eq(
    @avro_ipc.fingerprint_crc64(s),
    @avro_ipc.crc64_avro(@utf8.encode(canon)),
  )
}

///|
test "root facade single-object encoding roundtrip" {
  let s = @avro_ipc.parse_schema("\"string\"")
  let fp = @avro_ipc.fingerprint_crc64(s)
  let raw = @avro_ipc.encode_single_object(s, @schema.Datum::String("hello"))
  let (got_fp, got_d) = @avro_ipc.decode_single_object(raw, fn(f) {
    if f == fp {
      Some(s)
    } else {
      None
    }
  })
  assert_eq(got_fp, fp)
  assert_eq(got_d, @schema.Datum::String("hello"))
}

///|
test "root facade schema and protocol compatibility checks" {
  let w = @avro_ipc.parse_schema("\"int\"")
  let r = @avro_ipc.parse_schema("\"long\"")
  assert_eq(@avro_ipc.check_schema_compatibility(w, r).length(), 0)
  assert_eq(@avro_ipc.check_schema_compatibility(r, w).length(), 1)

  let p1 = @avro_ipc.parse_protocol(
    "{\"protocol\":\"P\",\"messages\":{\"m\":{\"request\":[],\"response\":\"int\"}}}",
  )
  let p2 = @avro_ipc.parse_protocol(
    "{\"protocol\":\"P\",\"messages\":{\"m\":{\"request\":[],\"response\":\"long\"}}}",
  )
  assert_eq(@avro_ipc.check_protocol_compatibility(p2, p1).length(), 0)
}

///|
test "root facade framing and hashing helpers" {
  let framed = @avro_ipc.encode_frame(b"avro")
  assert_eq(@avro_ipc.decode_frame(framed), b"avro")
  assert_eq(@avro_ipc.md5_string("").length(), 16)
  assert_eq(@avro_ipc.sha256(b"").length(), 32)
}

///|
test "root facade new_server and new_client_session roundtrip" {
  let p = @avro_ipc.parse_protocol(
    "{\"protocol\":\"Echo\",\"messages\":{\"hi\":{\"request\":[{\"name\":\"x\",\"type\":\"string\"}],\"response\":\"string\"}}}",
  )
  let srv = @avro_ipc.new_server(p)
  srv.register("hi", fn(args, _m) { @ipc.CallOutcome::Success(args["x"]) })
  let ss = srv.new_session(stateful=true)
  let cs = @avro_ipc.new_client_session(p, stateful=true)
  let resp = cs
    .call_with("hi", { "x": @schema.Datum::String("ok") }, req => {
      ss.handle_framed(req)
    })
    .unwrap()
  assert_eq(resp.payload, @schema.Datum::String("ok"))
}
