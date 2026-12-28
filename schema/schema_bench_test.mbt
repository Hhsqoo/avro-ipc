///|
let bench_simple_schema_json : String =
  #|{"type":"record","name":"Point","fields":[{"name":"x","type":"int"},{"name":"y","type":"int"},{"name":"label","type":"string"}]}

///|
let bench_complex_schema_json : String =
  #|{
  #|  "type": "record",
  #|  "name": "Order",
  #|  "namespace": "org.bench",
  #|  "fields": [
  #|    {"name": "id", "type": "long"},
  #|    {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "PAID", "SHIPPED"]}},
  #|    {"name": "note", "type": ["null", "string"]},
  #|    {"name": "items", "type": {"type": "array", "items": "int"}},
  #|    {"name": "attrs", "type": {"type": "map", "values": "string"}}
  #|  ]
  #|}

///|
let bench_v1_schema_json : String =
  #|{"type":"record","name":"Rec","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"}]}

///|
let bench_v2_schema_json : String =
  #|{"type":"record","name":"Rec","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"},{"name":"active","type":"boolean","default":true}]}

///|
test "bench schema simple record encode/decode" (b : @bench.T) {
  let s = @schema.parse_schema(bench_simple_schema_json)
  let d = @schema.Datum::Record({
    "x": @schema.Datum::Int(123),
    "y": @schema.Datum::Int(-456),
    "label": @schema.Datum::String("origin-point"),
  })
  b.bench(fn() {
    let raw = @schema.encode_datum(s, d) catch { _ => b"" }
    let out = @schema.decode_datum(s, raw) catch { _ => @schema.Datum::Null }
    b.keep(out)
  })
}

///|
test "bench schema complex nested record encode/decode" (b : @bench.T) {
  let (s, reg) = @schema.parse_schema_with_registry(bench_complex_schema_json)
  let d = @schema.Datum::Record({
    "id": @schema.Datum::Long(9876543210L),
    "status": @schema.Datum::Enum("PAID"),
    "note": @schema.Datum::Union(1, @schema.Datum::String("express delivery")),
    "items": @schema.Datum::Array([
      @schema.Datum::Int(10),
      @schema.Datum::Int(20),
      @schema.Datum::Int(30),
      @schema.Datum::Int(40),
    ]),
    "attrs": @schema.Datum::Map({
      "region": @schema.Datum::String("us-west"),
      "tier": @schema.Datum::String("gold"),
    }),
  })
  b.bench(fn() {
    let raw = @schema.encode_datum(s, d, registry=reg) catch { _ => b"" }
    let out = @schema.decode_datum(s, raw, registry=reg) catch {
      _ => @schema.Datum::Null
    }
    b.keep(out)
  })
}

///|
test "bench schema resolution v1->v2 evolution" (b : @bench.T) {
  let w = @schema.parse_schema(bench_v1_schema_json)
  let r = @schema.parse_schema(bench_v2_schema_json)
  let d = @schema.Datum::Record({
    "id": @schema.Datum::Int(42),
    "name": @schema.Datum::String("alice"),
  })
  let raw = @schema.encode_datum(w, d)
  b.bench(fn() {
    let out = @schema.decode_resolved(w, r, raw) catch {
      _ => @schema.Datum::Null
    }
    b.keep(out)
  })
}

///|
test "bench schema canonical form + crc64 fingerprint" (b : @bench.T) {
  let (s, reg) = @schema.parse_schema_with_registry(bench_complex_schema_json)
  b.bench(fn() { b.keep(@schema.fingerprint_crc64(s, registry=reg)) })
}

///|
test "bench schema single-object encoding roundtrip" (b : @bench.T) {
  let s = @schema.parse_schema(bench_simple_schema_json)
  let fp = @schema.fingerprint_crc64(s)
  let d = @schema.Datum::Record({
    "x": @schema.Datum::Int(7),
    "y": @schema.Datum::Int(8),
    "label": @schema.Datum::String("soe"),
  })
  b.bench(fn() {
    let raw = @schema.encode_single_object(s, d) catch { _ => b"" }
    let out = @schema.decode_single_object(raw, fn(f) {
      if f == fp {
        Some(s)
      } else {
        None
      }
    }) catch {
      _ => (0UL, @schema.Datum::Null)
    }
    b.keep(out)
  })
}
