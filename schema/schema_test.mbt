///|
test "parse and encode complex record with enum fixed union array map" {
  let schema_str =
    #|{
    #|  "type": "record",
    #|  "name": "Envelope",
    #|  "namespace": "org.example.rpc",
    #|  "fields": [
    #|    {"name": "id", "type": "long"},
    #|    {"name": "kind", "type": {"type": "enum", "name": "Kind", "symbols": ["FOO", "BAR", "BAZ"]}},
    #|    {"name": "hash", "type": {"type": "fixed", "name": "MD5", "size": 16}},
    #|    {"name": "tags", "type": {"type": "array", "items": "string"}},
    #|    {"name": "meta", "type": {"type": "map", "values": "bytes"}},
    #|    {"name": "note", "type": ["null", "string"], "default": null}
    #|  ]
    #|}
  let s = @schema.parse_schema(schema_str)
  let datum : @schema.Datum = @schema.Datum::Record({
    "id": @schema.Datum::Long(42L),
    "kind": @schema.Datum::Enum("BAR"),
    "hash": @schema.Datum::Fixed(b"0123456789012345"),
    "tags": @schema.Datum::Array([
      @schema.Datum::String("alpha"),
      @schema.Datum::String("beta"),
    ]),
    "meta": @schema.Datum::Map({ "k": @schema.Datum::Bytes(b"\x01\x02") }),
    "note": @schema.Datum::Union(1, @schema.Datum::String("ok")),
  })
  let bytes = @schema.encode_datum(s, datum)
  let decoded = @schema.decode_datum(s, bytes)
  assert_eq(decoded, datum)
}

///|
test "recursive linked list schema" {
  let schema_str =
    #|{
    #|  "type": "record",
    #|  "name": "Node",
    #|  "namespace": "demo",
    #|  "fields": [
    #|    {"name": "value", "type": "int"},
    #|    {"name": "next", "type": ["null", "Node"]}
    #|  ]
    #|}
  let (s, registry) = @schema.parse_schema_with_registry(schema_str)
  let tail : @schema.Datum = @schema.Datum::Record({
    "value": @schema.Datum::Int(2),
    "next": @schema.Datum::Union(0, @schema.Datum::Null),
  })
  let head : @schema.Datum = @schema.Datum::Record({
    "value": @schema.Datum::Int(1),
    "next": @schema.Datum::Union(1, tail),
  })
  let encoded = @schema.encode_datum(s, head, registry~)
  let decoded = @schema.decode_datum(s, encoded, registry~)
  assert_eq(decoded, head)
}

///|
test "negative block count with byte-size for array and map" {
  // Build array [10, 20, 30] split into negative-count block (-2, byte_size, 10, 20) + positive block (1, 30) + 0
  let block1 = @codec.Encoder::new()
  block1.write_int(10)
  block1.write_int(20)
  let block1_bytes = block1.to_bytes()
  let arr_enc = @codec.Encoder::new()
  arr_enc.write_long(-2L)
  arr_enc.write_long(block1_bytes.length().to_int64())
  arr_enc.write_raw_bytes(block1_bytes)
  arr_enc.write_long(1L)
  arr_enc.write_int(30)
  arr_enc.write_long(0L)
  let arr_schema = @schema.Schema::Array(@schema.Schema::Int)
  let decoded_arr = @schema.decode_datum(arr_schema, arr_enc.to_bytes())
  assert_eq(
    decoded_arr,
    @schema.Datum::Array([
      @schema.Datum::Int(10),
      @schema.Datum::Int(20),
      @schema.Datum::Int(30),
    ]),
  )

  // Build map {"a": 1, "b": 2} using negative block count (-2, byte_size, ...)
  let mblock = @codec.Encoder::new()
  mblock.write_string("a")
  mblock.write_int(1)
  mblock.write_string("b")
  mblock.write_int(2)
  let mblock_bytes = mblock.to_bytes()
  let map_enc = @codec.Encoder::new()
  map_enc.write_long(-2L)
  map_enc.write_long(mblock_bytes.length().to_int64())
  map_enc.write_raw_bytes(mblock_bytes)
  map_enc.write_long(0L)
  let map_schema = @schema.Schema::Map(@schema.Schema::Int)
  let decoded_map = @schema.decode_datum(map_schema, map_enc.to_bytes())
  assert_eq(
    decoded_map,
    @schema.Datum::Map({
      "a": @schema.Datum::Int(1),
      "b": @schema.Datum::Int(2),
    }),
  )
}

///|
test "negative datum and schema validation" {
  // Nested union rejected
  assert_true(
    (Ok(@schema.parse_schema("[[\"null\"]]")) catch { e => Err(e) })
    is Err(@schema.InvalidSchema(_)),
  )
  // Duplicate union branch rejected
  assert_true(
    (Ok(@schema.parse_schema("[\"int\", \"int\"]")) catch { e => Err(e) })
    is Err(@schema.InvalidSchema(_)),
  )
  // Enum index out of range
  let e_schema = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\"]}",
  )
  let enc = @codec.Encoder::new()
  enc.write_int(5)
  assert_true(
    (Ok(@schema.decode_datum(e_schema, enc.to_bytes())) catch { e => Err(e) })
    is Err(@schema.DecodeError(_)),
  )
  // Union index out of range
  let u_schema = @schema.Schema::Union([
    @schema.Schema::Null,
    @schema.Schema::String,
  ])
  let uenc = @codec.Encoder::new()
  uenc.write_long(2L)
  assert_true(
    (Ok(@schema.decode_datum(u_schema, uenc.to_bytes())) catch { e => Err(e) })
    is Err(@schema.DecodeError(_)),
  )
  // Invalid negative array block byte-size
  let bad_arr = @codec.Encoder::new()
  bad_arr.write_long(-1L)
  bad_arr.write_long(-5L)
  assert_true(
    (Ok(
      @schema.decode_datum(
        @schema.Schema::Array(@schema.Schema::Int),
        bad_arr.to_bytes(),
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.DecodeError(_)),
  )
  // Trailing bytes rejected
  let extra = @codec.Encoder::new()
  extra.write_int(7)
  extra.write_byte(b'\x00')
  assert_true(
    (Ok(@schema.decode_datum(@schema.Schema::Int, extra.to_bytes())) catch {
      e => Err(e)
    })
    is Err(@schema.DecodeError(_)),
  )
}

///|
test "strict schema identifier, namespace, fixed size, enum, record, and union checks" {
  // Invalid Avro identifier (starts with digit or contains hyphen)
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"record\",\"name\":\"1Bad\",\"fields\":[]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidName(_)),
  )
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"record\",\"name\":\"bad-name\",\"fields\":[]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidName(_)),
  )
  // Invalid namespace segments
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"record\",\"name\":\"Good\",\"namespace\":\"org.1bad\",\"fields\":[]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidName(_)),
  )
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"record\",\"name\":\"a..b.Good\",\"fields\":[]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidName(_)),
  )
  // Fixed size <= 0 rejected
  assert_true(
    (Ok(
      @schema.parse_schema("{\"type\":\"fixed\",\"name\":\"Zero\",\"size\":0}"),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidSchema(_)),
  )
  assert_true(
    (Ok(
      @schema.parse_schema("{\"type\":\"fixed\",\"name\":\"Neg\",\"size\":-4}"),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidSchema(_)),
  )
  // Empty enum symbols & duplicate enum symbols rejected
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"enum\",\"name\":\"Empty\",\"symbols\":[]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidSchema(_)),
  )
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"enum\",\"name\":\"Dup\",\"symbols\":[\"A\",\"A\"]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidSchema(_)),
  )
  // Duplicate record field name rejected
  assert_true(
    (Ok(
      @schema.parse_schema(
        "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"x\",\"type\":\"int\"},{\"name\":\"x\",\"type\":\"string\"}]}",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.DuplicateName(_)),
  )
  // Duplicate named type in union rejected
  assert_true(
    (Ok(
      @schema.parse_schema(
        "[{\"type\":\"fixed\",\"name\":\"F\",\"size\":4}, \"F\"]",
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.InvalidSchema(_)),
  )
  // Negative array block count with mismatched byte-size rejected
  let bad_arr = @codec.Encoder::new()
  bad_arr.write_long(-1L)
  bad_arr.write_long(3L) // claims 3 bytes, but int(1) is 1 byte + 2 extra
  bad_arr.write_int(1)
  bad_arr.write_byte(b'\x00')
  bad_arr.write_byte(b'\x00')
  bad_arr.write_long(0L)
  assert_true(
    (Ok(
      @schema.decode_datum(
        @schema.Schema::Array(@schema.Schema::Int),
        bad_arr.to_bytes(),
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.DecodeError(_)),
  )
  // Negative map block count with out-of-bounds byte-size rejected
  let bad_map = @codec.Encoder::new()
  bad_map.write_long(-1L)
  bad_map.write_long(999L)
  assert_true(
    (Ok(
      @schema.decode_datum(
        @schema.Schema::Map(@schema.Schema::Int),
        bad_map.to_bytes(),
      ),
    ) catch {
      e => Err(e)
    })
    is Err(@schema.DecodeError(_)),
  )
}
