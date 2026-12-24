///|
test "primitive promotions during schema resolution" {
  // int -> long, float, double
  let b_int = @schema.encode_datum(@schema.Schema::Int, @schema.Datum::Int(42))
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Int, @schema.Schema::Long, b_int),
    @schema.Datum::Long(42L),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Int, @schema.Schema::Float, b_int),
    @schema.Datum::Float((42.0 : Float)),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Int, @schema.Schema::Double, b_int),
    @schema.Datum::Double(42.0),
  )

  // long -> float, double
  let b_long = @schema.encode_datum(
    @schema.Schema::Long,
    @schema.Datum::Long(100L),
  )
  assert_eq(
    @schema.decode_resolved(@schema.Schema::Long, @schema.Schema::Float, b_long),
    @schema.Datum::Float((100.0 : Float)),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::Long,
      @schema.Schema::Double,
      b_long,
    ),
    @schema.Datum::Double(100.0),
  )

  // float -> double
  let b_flt = @schema.encode_datum(
    @schema.Schema::Float,
    @schema.Datum::Float((2.5 : Float)),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::Float,
      @schema.Schema::Double,
      b_flt,
    ),
    @schema.Datum::Double(2.5),
  )

  // string <-> bytes
  let b_str = @schema.encode_datum(
    @schema.Schema::String,
    @schema.Datum::String("avro"),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::String,
      @schema.Schema::Bytes,
      b_str,
    ),
    @schema.Datum::Bytes(b"avro"),
  )
  let b_raw = @schema.encode_datum(
    @schema.Schema::Bytes,
    @schema.Datum::Bytes(b"rpc"),
  )
  assert_eq(
    @schema.decode_resolved(
      @schema.Schema::Bytes,
      @schema.Schema::String,
      b_raw,
    ),
    @schema.Datum::String("rpc"),
  )
}

///|
test "record evolution: reorder, drop extra, alias, default, and missing required error" {
  let writer = @schema.parse_schema(
    (
      #|{
      #|  "type": "record",
      #|  "name": "User",
      #|  "fields": [
      #|    {"name": "legacy_id", "type": "int"},
      #|    {"name": "unused", "type": {"type": "array", "items": "string"}},
      #|    {"name": "name", "type": "string"}
      #|  ]
      #|}
    ),
  )
  let reader = @schema.parse_schema(
    (
      #|{
      #|  "type": "record",
      #|  "name": "User",
      #|  "fields": [
      #|    {"name": "name", "type": "string"},
      #|    {"name": "id", "type": "long", "aliases": ["legacy_id"]},
      #|    {"name": "role", "type": "string", "default": "member"}
      #|  ]
      #|}
    ),
  )
  let payload = @schema.encode_datum(
    writer,
    @schema.Datum::Record({
      "legacy_id": @schema.Datum::Int(7),
      "unused": @schema.Datum::Array([@schema.Datum::String("drop-me")]),
      "name": @schema.Datum::String("alice"),
    }),
  )
  let resolved = @schema.decode_resolved(writer, reader, payload)
  assert_eq(
    resolved,
    @schema.Datum::Record({
      "name": @schema.Datum::String("alice"),
      "id": @schema.Datum::Long(7L),
      "role": @schema.Datum::String("member"),
    }),
  )

  // Missing required reader field without default must fail
  let strict_reader = @schema.parse_schema(
    (
      #|{
      #|  "type": "record",
      #|  "name": "User",
      #|  "fields": [
      #|    {"name": "name", "type": "string"},
      #|    {"name": "mandatory_new", "type": "int"}
      #|  ]
      #|}
    ),
  )
  assert_true(
    (Ok(@schema.decode_resolved(writer, strict_reader, payload)) catch {
      e => Err(e)
    })
    is Err(@schema.ResolutionError(_)),
  )
}

///|
test "enum resolution with default fallback and union resolution" {
  let w_enum = @schema.parse_schema(
    (
      #|{"type": "enum", "name": "Color", "symbols": ["RED", "GREEN", "BLUE"]}
    ),
  )
  let r_enum_default = @schema.parse_schema(
    (
      #|{"type": "enum", "name": "Color", "symbols": ["RED", "UNKNOWN"], "default": "UNKNOWN"}
    ),
  )
  let r_enum_strict = @schema.parse_schema(
    (
      #|{"type": "enum", "name": "Color", "symbols": ["RED"]}
    ),
  )
  let encoded = @schema.encode_datum(w_enum, @schema.Datum::Enum("BLUE"))
  assert_eq(
    @schema.decode_resolved(w_enum, r_enum_default, encoded),
    @schema.Datum::Enum("UNKNOWN"),
  )
  assert_true(
    (Ok(@schema.decode_resolved(w_enum, r_enum_strict, encoded)) catch {
      e => Err(e)
    })
    is Err(@schema.ResolutionError(_)),
  )

  // Non-union writer -> union reader (promotion int -> long)
  let w_int = @schema.Schema::Int
  let r_union = @schema.Schema::Union([
    @schema.Schema::Null,
    @schema.Schema::Long,
  ])
  let b_i = @schema.encode_datum(w_int, @schema.Datum::Int(99))
  assert_eq(
    @schema.decode_resolved(w_int, r_union, b_i),
    @schema.Datum::Union(1, @schema.Datum::Long(99L)),
  )

  // Union writer -> non-union reader
  let w_union = @schema.Schema::Union([
    @schema.Schema::Null,
    @schema.Schema::Int,
  ])
  let b_u = @schema.encode_datum(
    w_union,
    @schema.Datum::Union(1, @schema.Datum::Int(55)),
  )
  assert_eq(
    @schema.decode_resolved(w_union, @schema.Schema::Double, b_u),
    @schema.Datum::Double(55.0),
  )

  // Incompatible fixed size must fail
  let wf = @schema.parse_schema(
    (
      #|{"type": "fixed", "name": "Hash", "size": 4}
    ),
  )
  let rf = @schema.parse_schema(
    (
      #|{"type": "fixed", "name": "Hash", "size": 8}
    ),
  )
  let bf = @schema.encode_datum(wf, @schema.Datum::Fixed(b"1234"))
  assert_true(
    (Ok(@schema.decode_resolved(wf, rf, bf)) catch { e => Err(e) })
    is Err(@schema.ResolutionError(_)),
  )
}

///|
test "schema resolution with complex defaults, type aliases, and union-to-union" {
  let writer = @schema.parse_schema(
    (
      #|{
      #|  "type": "record",
      #|  "name": "OldPacket",
      #|  "fields": [
      #|    {"name": "payload", "type": ["null", "int", "string"]}
      #|  ]
      #|}
    ),
  )
  let reader = @schema.parse_schema(
    (
      #|{
      #|  "type": "record",
      #|  "name": "NewPacket",
      #|  "aliases": ["OldPacket"],
      #|  "fields": [
      #|    {"name": "payload", "type": ["bytes", "long", "null"]},
      #|    {"name": "tags", "type": {"type": "array", "items": "string"}, "default": ["a", "b"]},
      #|    {"name": "attrs", "type": {"type": "map", "values": "int"}, "default": {"k": 7}},
      #|    {"name": "sig", "type": {"type": "fixed", "name": "Sig4", "size": 4}, "default": "ABCD"},
      #|    {"name": "state", "type": {"type": "enum", "name": "State", "symbols": ["INIT", "RUN"]}, "default": "INIT"},
      #|    {"name": "opt", "type": ["string", "null"], "default": "fallback"},
      #|    {"name": "nested", "type": {"type": "record", "name": "Meta", "fields": [{"name": "v", "type": "int"}]}, "default": {"v": 3}}
      #|  ]
      #|}
    ),
  )
  // Writer sends union branch 1 (int 12) -> Reader union branch 1 (long 12L)
  let bytes = @schema.encode_datum(
    writer,
    @schema.Datum::Record({
      "payload": @schema.Datum::Union(1, @schema.Datum::Int(12)),
    }),
  )
  let resolved = @schema.decode_resolved(writer, reader, bytes)
  assert_eq(
    resolved,
    @schema.Datum::Record({
      "payload": @schema.Datum::Union(1, @schema.Datum::Long(12L)),
      "tags": @schema.Datum::Array([
        @schema.Datum::String("a"),
        @schema.Datum::String("b"),
      ]),
      "attrs": @schema.Datum::Map({ "k": @schema.Datum::Int(7) }),
      "sig": @schema.Datum::Fixed(b"ABCD"),
      "state": @schema.Datum::Enum("INIT"),
      "opt": @schema.Datum::Union(0, @schema.Datum::String("fallback")),
      "nested": @schema.Datum::Record({ "v": @schema.Datum::Int(3) }),
    }),
  )
  // Incompatible primitive types (boolean -> int) must fail
  let b_bool = @schema.encode_datum(
    @schema.Schema::Boolean,
    @schema.Datum::Boolean(true),
  )
  assert_true(
    (Ok(
      @schema.decode_resolved(
        @schema.Schema::Boolean,
        @schema.Schema::Int,
        b_bool,
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.ResolutionError(_)),
  )
}
