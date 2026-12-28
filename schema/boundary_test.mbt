///|
test "schema recursive linked list binary, canonical, and JSON roundtrip" {
  let (s, reg) = @schema.parse_schema_with_registry(
    (
      #|{
      #|  "type": "record",
      #|  "name": "ListNode",
      #|  "namespace": "org.list",
      #|  "fields": [
      #|    {"name": "val", "type": "int"},
      #|    {"name": "next", "type": ["null", "ListNode"]}
      #|  ]
      #|}
    ),
  )
  let n3 = @schema.Datum::Record({
    "val": @schema.Datum::Int(3),
    "next": @schema.Datum::Union(0, @schema.Datum::Null),
  })
  let n2 = @schema.Datum::Record({
    "val": @schema.Datum::Int(2),
    "next": @schema.Datum::Union(1, n3),
  })
  let n1 = @schema.Datum::Record({
    "val": @schema.Datum::Int(1),
    "next": @schema.Datum::Union(1, n2),
  })
  let bin = @schema.encode_datum(s, n1, registry=reg)
  assert_eq(@schema.decode_datum(s, bin, registry=reg), n1)
  let j = @schema.datum_to_json(s, n1, registry=reg)
  assert_eq(@schema.datum_from_json(s, j, registry=reg), n1)
  let canon = @schema.to_canonical_json(s, registry=reg)
  assert_true(canon.contains("\"org.list.ListNode\""))
}

///|
test "schema resolution all valid primitive promotions" {
  // int -> long, float, double
  let enc_i = @schema.encode_datum(@schema.Schema::Int, @schema.Datum::Int(42))
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Int, @schema.Schema::Long, enc_i),
    @schema.Datum::Long(42L),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Int, @schema.Schema::Float, enc_i),
    @schema.Datum::Float(Float::from_int(42)),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Int, @schema.Schema::Double, enc_i),
    @schema.Datum::Double(42.0),
  )
  // long -> float, double
  let enc_l = @schema.encode_datum(
    @schema.Schema::Long,
    @schema.Datum::Long(100L),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Long, @schema.Schema::Float, enc_l),
    @schema.Datum::Float(Float::from_int64(100L)),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Long, @schema.Schema::Double, enc_l),
    @schema.Datum::Double(100.0),
  )
  // float -> double
  let enc_f = @schema.encode_datum(
    @schema.Schema::Float,
    @schema.Datum::Float(Float::from_double(1.5)),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::Float,
      @schema.Schema::Double,
      enc_f,
    ),
    @schema.Datum::Double(1.5),
  )
  // string <-> bytes
  let enc_s = @schema.encode_datum(
    @schema.Schema::String,
    @schema.Datum::String("abc"),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::String,
      @schema.Schema::Bytes,
      enc_s,
    ),
    @schema.Datum::Bytes(b"abc"),
  )
  let enc_b = @schema.encode_datum(
    @schema.Schema::Bytes,
    @schema.Datum::Bytes(b"xyz"),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::Bytes,
      @schema.Schema::String,
      enc_b,
    ),
    @schema.Datum::String("xyz"),
  )
}

///|
test "schema resolution rejects invalid primitive narrowings" {
  let enc_l = @schema.encode_datum(
    @schema.Schema::Long,
    @schema.Datum::Long(1L),
  )
  let mut err1 = false
  ignore(
    @schema.decode_resolved(@schema.Schema::Long, @schema.Schema::Int, enc_l) catch {
      @schema.SchemaError::ResolutionError(_) => {
        err1 = true
        @schema.Datum::Null
      }
      _ => @schema.Datum::Null
    },
  )
  assert_true(err1)

  let enc_d = @schema.encode_datum(
    @schema.Schema::Double,
    @schema.Datum::Double(1.0),
  )
  let mut err2 = false
  ignore(
    @schema.decode_resolved(
      @schema.Schema::Double,
      @schema.Schema::Float,
      enc_d,
    ) catch {
      @schema.SchemaError::ResolutionError(_) => {
        err2 = true
        @schema.Datum::Null
      }
      _ => @schema.Datum::Null
    },
  )
  assert_true(err2)
}

///|
test "schema array and map negative block counts with byte size validation" {
  // Valid negative block count: -2 items, byte_size=2, items=[1, 2], end=0
  let enc = @codec.Encoder::new()
  enc.write_long(-2L)
  enc.write_long(2L)
  enc.write_int(1)
  enc.write_int(2)
  enc.write_long(0L)
  let arr_s = @schema.Schema::Array(@schema.Schema::Int)
  assert_eq(
    @schema.decode_datum(arr_s, enc.to_bytes()),
    @schema.Datum::Array([@schema.Datum::Int(1), @schema.Datum::Int(2)]),
  )

  // Mismatched byte size rejected
  let bad = @codec.Encoder::new()
  bad.write_long(-1L)
  bad.write_long(5L) // claims 5 bytes, only 1 follows
  bad.write_int(1)
  bad.write_long(0L)
  let mut mismatch = false
  ignore(
    @schema.decode_datum(arr_s, bad.to_bytes()) catch {
      @schema.SchemaError::DecodeError(_) => {
        mismatch = true
        @schema.Datum::Null
      }
      _ => @schema.Datum::Null
    },
  )
  assert_true(mismatch)
}

///|
test "schema rejects out-of-range union and enum indices" {
  let u_s = @schema.Schema::Union([@schema.Schema::Null, @schema.Schema::Int])
  let enc_u = @codec.Encoder::new()
  enc_u.write_long(5L)
  let mut u_err = false
  ignore(
    @schema.decode_datum(u_s, enc_u.to_bytes()) catch {
      @schema.SchemaError::DecodeError(_) => {
        u_err = true
        @schema.Datum::Null
      }
      _ => @schema.Datum::Null
    },
  )
  assert_true(u_err)

  let e_s = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"Color\",\"symbols\":[\"RED\",\"BLUE\"]}",
  )
  let enc_e = @codec.Encoder::new()
  enc_e.write_int(9)
  let mut e_err = false
  ignore(
    @schema.decode_datum(e_s, enc_e.to_bytes()) catch {
      @schema.SchemaError::DecodeError(_) => {
        e_err = true
        @schema.Datum::Null
      }
      _ => @schema.Datum::Null
    },
  )
  assert_true(e_err)
}

///|
test "schema resolution enum default symbol fallback vs missing default rejection" {
  let w_enum = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"Status\",\"symbols\":[\"OK\",\"LEGACY\"]}",
  )
  let r_with_def = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"Status\",\"symbols\":[\"OK\",\"UNKNOWN\"],\"default\":\"UNKNOWN\"}",
  )
  let r_no_def = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"Status\",\"symbols\":[\"OK\"]}",
  )
  let enc = @schema.encode_datum(w_enum, @schema.Datum::Enum("LEGACY"))
  assert_eq(
    @schema.decode_resolved(w_enum, r_with_def, enc),
    @schema.Datum::Enum("UNKNOWN"),
  )
  let mut no_def_err = false
  ignore(
    @schema.decode_resolved(w_enum, r_no_def, enc) catch {
      @schema.SchemaError::ResolutionError(_) => {
        no_def_err = true
        @schema.Datum::Null
      }
      _ => @schema.Datum::Null
    },
  )
  assert_true(no_def_err)
}

///|
test "schema invalid definitions rejected (empty union, nested union, bad names, bad fixed)" {
  let bad_schemas : Array[String] = [
    "[]", "[\"null\", [\"int\"]]", "[\"int\", \"int\"]", "{\"type\":\"fixed\",\"name\":\"F\",\"size\":0}",
    "{\"type\":\"fixed\",\"name\":\"F\",\"size\":-4}", "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"A\"]}",
    "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\"],\"default\":\"MISSING\"}",
    "{\"type\":\"record\",\"name\":\"123Bad\",\"fields\":[]}", "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"},{\"name\":\"a\",\"type\":\"int\"}]}",
  ]
  for js in bad_schemas {
    let mut rejected = false
    ignore(
      @schema.parse_schema(js) catch {
        _ => {
          rejected = true
          @schema.Schema::Null
        }
      },
    )
    assert_true(rejected)
  }
}

///|
test "schema logical types edge cases (time-micros, negative decimal, date pre-1970, bad uuid)" {
  let date_s = @schema.parse_schema(
    "{\"type\":\"int\",\"logicalType\":\"date\"}",
  )
  @schema.validate_logical_datum(date_s, @schema.Datum::Int(-365))

  let tmicro_s = @schema.parse_schema(
    "{\"type\":\"long\",\"logicalType\":\"time-micros\"}",
  )
  @schema.validate_logical_datum(tmicro_s, @schema.Datum::Long(0L))
  let mut neg_tm = false
  @schema.validate_logical_datum(tmicro_s, @schema.Datum::Long(-1L)) catch {
    _ => neg_tm = true
  }
  assert_true(neg_tm)

  // Negative two's complement decimal: -123 = 0xFF85 fits in precision 3
  let dec_s = @schema.parse_schema(
    "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":3,\"scale\":1}",
  )
  @schema.validate_logical_datum(dec_s, @schema.Datum::Bytes(b"\xFF\x85"))
  // -1000 = 0xFC18 has 4 digits > precision 3
  let mut neg_ovf = false
  @schema.validate_logical_datum(dec_s, @schema.Datum::Bytes(b"\xFC\x18")) catch {
    _ => neg_ovf = true
  }
  assert_true(neg_ovf)

  // Fixed decimal with precision too large for fixed size ignores logicalType per spec
  let ignored_dec = @schema.parse_schema(
    "{\"type\":\"fixed\",\"name\":\"Tiny\",\"size\":1,\"logicalType\":\"decimal\",\"precision\":10}",
  )
  match ignored_dec {
    @schema.Schema::Fixed(_) => ()
    _ => fail("expected invalid fixed decimal logicalType to be ignored")
  }
}

///|
test "schema JSON datum negative cases (multi-key union, unknown tag, null in non-null union)" {
  let u = @schema.Schema::Union([@schema.Schema::Int, @schema.Schema::String])
  let j_null = @json.parse("null")
  let mut err_null = false
  ignore(
    @schema.datum_from_json(u, j_null) catch {
      _ => {
        err_null = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(err_null)

  let j_multi = @json.parse("{\"int\":1,\"string\":\"a\"}")
  let mut err_multi = false
  ignore(
    @schema.datum_from_json(u, j_multi) catch {
      _ => {
        err_multi = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(err_multi)

  let j_badtag = @json.parse("{\"boolean\":true}")
  let mut err_tag = false
  ignore(
    @schema.datum_from_json(u, j_badtag) catch {
      _ => {
        err_tag = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(err_tag)
}

///|
test "schema resolution record field reordering, removal, and default fill" {
  let w = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"drop_me\",\"type\":\"string\"},{\"name\":\"b\",\"type\":\"int\"},{\"name\":\"a\",\"type\":\"string\"}]}",
  )
  let r = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"b\",\"type\":\"long\"},{\"name\":\"c\",\"type\":\"boolean\",\"default\":true}]}",
  )
  let d = @schema.Datum::Record({
    "drop_me": @schema.Datum::String("skip-this"),
    "b": @schema.Datum::Int(7),
    "a": @schema.Datum::String("keep"),
  })
  let raw = @schema.encode_datum(w, d)
  let out = @schema.decode_resolved(w, r, raw)
  assert_eq(
    out,
    @schema.Datum::Record({
      "a": @schema.Datum::String("keep"),
      "b": @schema.Datum::Long(7L),
      "c": @schema.Datum::Boolean(true),
    }),
  )
}

///|
test "schema resolution record and field aliases across namespaces" {
  let w = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"OldRec\",\"namespace\":\"v1\",\"fields\":[{\"name\":\"old_f\",\"type\":\"int\"}]}",
  )
  let r = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"NewRec\",\"namespace\":\"v2\",\"aliases\":[\"v1.OldRec\"],\"fields\":[{\"name\":\"new_f\",\"type\":\"long\",\"aliases\":[\"old_f\"]}]}",
  )
  let raw = @schema.encode_datum(
    w,
    @schema.Datum::Record({ "old_f": @schema.Datum::Int(99) }),
  )
  assert_eq(
    @schema.decode_resolved(w, r, raw),
    @schema.Datum::Record({ "new_f": @schema.Datum::Long(99L) }),
  )
}

///|
test "schema decode_datum_with_limits enforces map entries, map key length, and fixed size" {
  let tight : @schema.DecodeLimits = {
    max_nesting_depth: 10,
    max_collection_items: 2,
    max_bytes_length: 4,
  }
  let map_s = @schema.Schema::Map(@schema.Schema::Int)
  let big_map = @schema.encode_datum(
    map_s,
    @schema.Datum::Map({
      "a": @schema.Datum::Int(1),
      "b": @schema.Datum::Int(2),
      "c": @schema.Datum::Int(3),
    }),
  )
  let mut m_err = false
  ignore(
    @schema.decode_datum_with_limits(map_s, big_map, tight) catch {
      _ => {
        m_err = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(m_err)

  let long_key_map = @schema.encode_datum(
    map_s,
    @schema.Datum::Map({ "toolongkey": @schema.Datum::Int(1) }),
  )
  let mut k_err = false
  ignore(
    @schema.decode_datum_with_limits(map_s, long_key_map, tight) catch {
      _ => {
        k_err = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(k_err)

  let fix_s = @schema.parse_schema(
    "{\"type\":\"fixed\",\"name\":\"F8\",\"size\":8}",
  )
  let mut f_err = false
  ignore(
    @schema.decode_datum_with_limits(fix_s, b"12345678", tight) catch {
      _ => {
        f_err = true
        @schema.Datum::Null
      }
    },
  )
  assert_true(f_err)
}

///|
test "schema JSON datum named record and enum union tags" {
  let (s, reg) = @schema.parse_schema_with_registry(
    (
      #|{
      #|  "type": "record",
      #|  "name": "Wrap",
      #|  "namespace": "ns",
      #|  "fields": [
      #|    {"name": "choice", "type": [
      #|      "null",
      #|      {"type": "enum", "name": "Kind", "symbols": ["X", "Y"]},
      #|      {"type": "fixed", "name": "F2", "size": 2}
      #|    ]}
      #|  ]
      #|}
    ),
  )
  let d_enum = @schema.Datum::Record({
    "choice": @schema.Datum::Union(1, @schema.Datum::Enum("Y")),
  })
  let j_enum = @schema.datum_to_json(s, d_enum, registry=reg)
  assert_eq(@schema.datum_from_json(s, j_enum, registry=reg), d_enum)

  let d_fix = @schema.Datum::Record({
    "choice": @schema.Datum::Union(2, @schema.Datum::Fixed(b"\x01\xFE")),
  })
  let j_fix = @schema.datum_to_json(s, d_fix, registry=reg)
  assert_eq(@schema.datum_from_json(s, j_fix, registry=reg), d_fix)
}

///|
test "schema single-object encoding rejects trailing bytes" {
  let s = @schema.Schema::Int
  let fp = @schema.fingerprint_crc64(s)
  let good = @schema.encode_single_object(s, @schema.Datum::Int(5))
  let buf = Buffer(capacity=good.length() + 1)
  buf.write_bytesview(good)
  buf.write_byte(b'\x00')
  let mut trail = false
  ignore(
    @schema.decode_single_object(buf.to_bytes(), fn(f) {
      if f == fp {
        Some(s)
      } else {
        None
      }
    }) catch {
      _ => {
        trail = true
        (0UL, @schema.Datum::Null)
      }
    },
  )
  assert_true(trail)
}
