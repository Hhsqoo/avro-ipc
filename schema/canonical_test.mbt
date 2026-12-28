///|
test "parsing canonical form strips non-essential attributes and expands fullnames" {
  let raw =
    #|{
    #|  "type": "record",
    #|  "name": "Event",
    #|  "namespace": "com.example",
    #|  "doc": "An event record",
    #|  "aliases": ["OldEvent"],
    #|  "fields": [
    #|    {"name": "id", "type": {"type": "long", "logicalType": "timestamp-millis"}, "doc": "ts", "default": 0, "order": "descending"},
    #|    {"name": "kind", "type": {"type": "enum", "name": "Kind", "symbols": ["A", "B"], "doc": "enum doc"}}
    #|  ]
    #|}
  let (s, reg) = @schema.parse_schema_with_registry(raw)
  let canon = @schema.to_canonical_json(s, registry=reg)
  assert_eq(
    canon, "{\"name\":\"com.example.Event\",\"type\":\"record\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"kind\",\"type\":{\"name\":\"com.example.Kind\",\"type\":\"enum\",\"symbols\":[\"A\",\"B\"]}}]}",
  )
  // Fingerprints are deterministic and non-empty
  let fp64 = @schema.fingerprint_crc64(s, registry=reg)
  assert_eq(fp64, @codec.crc64_avro_string(canon))
  assert_eq(@schema.fingerprint_md5(s, registry=reg).length(), 16)
  assert_eq(@schema.fingerprint_sha256(s, registry=reg).length(), 32)
}

///|
test "single-object encoding round-trip and error rejection" {
  let (s, reg) = @schema.parse_schema_with_registry(
    "{\"type\":\"record\",\"name\":\"Ping\",\"fields\":[{\"name\":\"seq\",\"type\":\"int\"},{\"name\":\"msg\",\"type\":\"string\"}]}",
  )
  let datum = @schema.Datum::Record({
    "seq": @schema.Datum::Int(42),
    "msg": @schema.Datum::String("hello-soe"),
  })
  let encoded = @schema.encode_single_object(s, datum, registry=reg)
  assert_eq(encoded[0], b'\xC3')
  assert_eq(encoded[1], b'\x01')
  let expected_fp = @schema.fingerprint_crc64(s, registry=reg)
  let (fp, decoded) = @schema.decode_single_object(
    encoded,
    fn(f) { if f == expected_fp { Some(s) } else { None } },
    registry=reg,
  )
  assert_eq(fp, expected_fp)
  assert_eq(decoded, datum)

  // Bad magic rejected
  let bad_magic = b"\xC3\x02\x00\x00\x00\x00\x00\x00\x00\x00"
  let mut bad_magic_err = false
  ignore(
    @schema.decode_single_object(bad_magic, fn(_) { Some(s) }) catch {
      _ => {
        bad_magic_err = true
        (0UL, @schema.Datum::Null)
      }
    },
  )
  assert_true(bad_magic_err)

  // Truncated rejected
  let mut trunc_err = false
  ignore(
    @schema.decode_single_object(b"\xC3\x01\x00", fn(_) { Some(s) }) catch {
      _ => {
        trunc_err = true
        (0UL, @schema.Datum::Null)
      }
    },
  )
  assert_true(trunc_err)

  // Unknown fingerprint rejected
  let mut unknown_fp_err = false
  ignore(
    @schema.decode_single_object(encoded, fn(_) { None }) catch {
      _ => {
        unknown_fp_err = true
        (0UL, @schema.Datum::Null)
      }
    },
  )
  assert_true(unknown_fp_err)
}

///|
test "logical types parsing, validation, and wire round-trip" {
  let uuid_schema = @schema.parse_schema(
    "{\"type\":\"string\",\"logicalType\":\"uuid\"}",
  )
  assert_eq(
    uuid_schema,
    @schema.Schema::Logical(@schema.LogicalType::Uuid, @schema.Schema::String),
  )
  @schema.validate_logical_datum(
    uuid_schema,
    @schema.Datum::String("550e8400-e29b-41d4-a716-446655440000"),
  )
  let mut bad_uuid = false
  @schema.validate_logical_datum(
    uuid_schema,
    @schema.Datum::String("not-a-uuid"),
  ) catch {
    _ => bad_uuid = true
  }
  assert_true(bad_uuid)

  // time-millis range check
  let tm_schema = @schema.parse_schema(
    "{\"type\":\"int\",\"logicalType\":\"time-millis\"}",
  )
  @schema.validate_logical_datum(tm_schema, @schema.Datum::Int(86_399_999))
  let mut bad_tm = false
  @schema.validate_logical_datum(tm_schema, @schema.Datum::Int(86_400_000)) catch {
    _ => bad_tm = true
  }
  assert_true(bad_tm)

  // decimal precision check
  let dec_schema = @schema.parse_schema(
    "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":4,\"scale\":2}",
  )
  // 1234 = 0x04D2 fits in precision 4
  @schema.validate_logical_datum(dec_schema, @schema.Datum::Bytes(b"\x04\xD2"))
  // 10000 = 0x2710 has 5 digits > precision 4
  let mut bad_dec = false
  @schema.validate_logical_datum(dec_schema, @schema.Datum::Bytes(b"\x27\x10")) catch {
    _ => bad_dec = true
  }
  assert_true(bad_dec)

  // duration on fixed(12)
  let dur_schema = @schema.parse_schema(
    "{\"type\":\"fixed\",\"name\":\"Dur\",\"size\":12,\"logicalType\":\"duration\"}",
  )
  let dur_val = @schema.Datum::Fixed(
    b"\x01\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00",
  )
  @schema.validate_logical_datum(dur_schema, dur_val)
  let enc = @schema.encode_datum(dur_schema, dur_val)
  assert_eq(@schema.decode_datum(dur_schema, enc), dur_val)

  // Unknown logical type is ignored per Avro 1.12.0 spec
  let ignored = @schema.parse_schema(
    "{\"type\":\"int\",\"logicalType\":\"custom-unknown\"}",
  )
  assert_eq(ignored, @schema.Schema::Int)
}

///|
test "avro JSON datum encoding and decoding with tagged unions" {
  let (s, reg) = @schema.parse_schema_with_registry(
    (
      #|{
      #|  "type": "record",
      #|  "name": "Envelope",
      #|  "namespace": "org.test",
      #|  "fields": [
      #|    {"name": "opt", "type": ["null", "string", "int"]},
      #|    {"name": "raw", "type": "bytes"},
      #|    {"name": "tags", "type": {"type": "array", "items": "string"}}
      #|  ]
      #|}
    ),
  )
  let d1 = @schema.Datum::Record({
    "opt": @schema.Datum::Union(1, @schema.Datum::String("hi")),
    "raw": @schema.Datum::Bytes(b"\x00\x41\xFF"),
    "tags": @schema.Datum::Array([@schema.Datum::String("v1")]),
  })
  let j1 = @schema.datum_to_json(s, d1, registry=reg)
  assert_eq(@schema.datum_from_json(s, j1, registry=reg), d1)

  let d2 = @schema.Datum::Record({
    "opt": @schema.Datum::Union(0, @schema.Datum::Null),
    "raw": @schema.Datum::Bytes(b""),
    "tags": @schema.Datum::Array([]),
  })
  let j2 = @schema.datum_to_json(s, d2, registry=reg)
  assert_eq(@schema.datum_from_json(s, j2, registry=reg), d2)
}

///|
test "decode_datum_with_limits enforces depth, collection, and bytes bounds" {
  // Bytes length limit
  let bytes_enc = @schema.encode_datum(
    @schema.Schema::Bytes,
    @schema.Datum::Bytes(b"0123456789"),
  )
  let tight : @schema.DecodeLimits = {
    max_nesting_depth: 4,
    max_collection_items: 3,
    max_bytes_length: 5,
  }
  let mut bytes_rejected = false
  ignore(
    @schema.decode_datum_with_limits(@schema.Schema::Bytes, bytes_enc, tight) catch {
      _ => {
        bytes_rejected = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(bytes_rejected)

  // Collection items limit
  let arr_schema = @schema.Schema::Array(@schema.Schema::Int)
  let arr_enc = @schema.encode_datum(
    arr_schema,
    @schema.Datum::Array([
      @schema.Datum::Int(1),
      @schema.Datum::Int(2),
      @schema.Datum::Int(3),
      @schema.Datum::Int(4),
    ]),
  )
  let mut arr_rejected = false
  ignore(
    @schema.decode_datum_with_limits(arr_schema, arr_enc, tight) catch {
      _ => {
        arr_rejected = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(arr_rejected)

  // Nesting depth limit with recursive list
  let (node_s, reg) = @schema.parse_schema_with_registry(
    "{\"type\":\"record\",\"name\":\"Node\",\"fields\":[{\"name\":\"next\",\"type\":[\"null\",\"Node\"]}]}",
  )
  let mut cur = @schema.Datum::Record({
    "next": @schema.Datum::Union(0, @schema.Datum::Null),
  })
  for _ in 0..<5 {
    cur = @schema.Datum::Record({ "next": @schema.Datum::Union(1, cur) })
  }
  let node_enc = @schema.encode_datum(node_s, cur, registry=reg)
  let mut depth_rejected = false
  ignore(
    @schema.decode_datum_with_limits(node_s, node_enc, tight, registry=reg) catch {
      _ => {
        depth_rejected = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(depth_rejected)
}
