///|
/// Official Apache Avro 1.12.0 Single-Object Encoding 2-byte magic header [0xC3, 0x01].
pub const SINGLE_OBJECT_MAGIC_0 : Byte = b'\xC3'

///|
/// Second byte (`0x01`) of the Avro Single-Object Encoding magic header.
pub const SINGLE_OBJECT_MAGIC_1 : Byte = b'\x01'

///|
fn write_json_escaped_string(buf : StringBuilder, s : String) -> Unit {
  buf.write_string(Json::string(s).stringify())
}

///|
fn write_canonical_schema(
  buf : StringBuilder,
  schema : Schema,
  seen : Map[String, Bool],
  registry : Map[String, Schema],
) -> Unit {
  let s = unwrap_logical(schema)
  match s {
    Null => buf.write_string("\"null\"")
    Boolean => buf.write_string("\"boolean\"")
    Int => buf.write_string("\"int\"")
    Long => buf.write_string("\"long\"")
    Float => buf.write_string("\"float\"")
    Double => buf.write_string("\"double\"")
    Bytes => buf.write_string("\"bytes\"")
    String => buf.write_string("\"string\"")
    NamedRef(full) =>
      if seen.contains(full) {
        write_json_escaped_string(buf, full)
      } else {
        match registry.get(full) {
          Some(target) => write_canonical_schema(buf, target, seen, registry)
          None => write_json_escaped_string(buf, full)
        }
      }
    Array(items) => {
      buf.write_string("{\"type\":\"array\",\"items\":")
      write_canonical_schema(buf, items, seen, registry)
      buf.write_char('}')
    }
    Map(values) => {
      buf.write_string("{\"type\":\"map\",\"values\":")
      write_canonical_schema(buf, values, seen, registry)
      buf.write_char('}')
    }
    Union(branches) => {
      buf.write_char('[')
      for i in 0..<branches.length() {
        if i > 0 {
          buf.write_char(',')
        }
        write_canonical_schema(buf, branches[i], seen, registry)
      }
      buf.write_char(']')
    }
    Record(r) =>
      if seen.contains(r.fullname) {
        write_json_escaped_string(buf, r.fullname)
      } else {
        seen[r.fullname] = true
        buf.write_string("{\"name\":")
        write_json_escaped_string(buf, r.fullname)
        buf.write_string(",\"type\":\"record\",\"fields\":[")
        for i in 0..<r.fields.length() {
          if i > 0 {
            buf.write_char(',')
          }
          let f = r.fields[i]
          buf.write_string("{\"name\":")
          write_json_escaped_string(buf, f.name)
          buf.write_string(",\"type\":")
          write_canonical_schema(buf, f.schema, seen, registry)
          buf.write_char('}')
        }
        buf.write_string("]}")
      }
    Enum(e) =>
      if seen.contains(e.fullname) {
        write_json_escaped_string(buf, e.fullname)
      } else {
        seen[e.fullname] = true
        buf.write_string("{\"name\":")
        write_json_escaped_string(buf, e.fullname)
        buf.write_string(",\"type\":\"enum\",\"symbols\":[")
        for i in 0..<e.symbols.length() {
          if i > 0 {
            buf.write_char(',')
          }
          write_json_escaped_string(buf, e.symbols[i])
        }
        buf.write_string("]}")
      }
    Fixed(f) =>
      if seen.contains(f.fullname) {
        write_json_escaped_string(buf, f.fullname)
      } else {
        seen[f.fullname] = true
        buf.write_string("{\"name\":")
        write_json_escaped_string(buf, f.fullname)
        buf.write_string(",\"type\":\"fixed\",\"size\":\{f.size}}")
      }
    Logical(_, inner) => write_canonical_schema(buf, inner, seen, registry)
  }
}

///|
/// Converts an Avro Schema into its Apache Avro 1.12.0 Parsing Canonical Form JSON string.
pub fn to_canonical_json(
  schema : Schema,
  registry~ : Map[String, Schema] = Map([]),
) -> String {
  let buf = StringBuilder(capacity=128)
  let seen : Map[String, Bool] = Map([])
  write_canonical_schema(buf, schema, seen, registry)
  buf.to_string()
}

///|
/// Computes the 64-bit CRC-64-AVRO Rabin fingerprint of a schema's Parsing Canonical Form.
pub fn fingerprint_crc64(
  schema : Schema,
  registry~ : Map[String, Schema] = Map([]),
) -> UInt64 {
  @codec.crc64_avro_string(to_canonical_json(schema, registry~))
}

///|
/// Computes the 16-byte MD5 fingerprint of a schema's Parsing Canonical Form.
pub fn fingerprint_md5(
  schema : Schema,
  registry~ : Map[String, Schema] = Map([]),
) -> Bytes {
  @codec.md5_string(to_canonical_json(schema, registry~))
}

///|
/// Computes the 32-byte SHA-256 fingerprint of a schema's Parsing Canonical Form.
pub fn fingerprint_sha256(
  schema : Schema,
  registry~ : Map[String, Schema] = Map([]),
) -> Bytes {
  @codec.sha256_string(to_canonical_json(schema, registry~))
}

///|
/// Encodes a datum using Apache Avro 1.12.0 Single-Object Encoding:
/// 2-byte magic [0xC3, 0x01] + 8-byte little-endian CRC-64-AVRO fingerprint + binary datum.
pub fn encode_single_object(
  schema : Schema,
  datum : Datum,
  registry~ : Map[String, Schema] = Map([]),
) -> Bytes raise SchemaError {
  let fp = fingerprint_crc64(schema, registry~)
  let enc = @codec.Encoder::new(size_hint=64)
  enc.write_byte(SINGLE_OBJECT_MAGIC_0)
  enc.write_byte(SINGLE_OBJECT_MAGIC_1)
  enc.write_raw_bytes(@codec.u64_to_le_bytes(fp))
  encode_datum_into(enc, schema, datum, registry~)
  enc.to_bytes()
}

///|
/// Decodes an Apache Avro 1.12.0 Single-Object Encoded payload, returning the
/// 64-bit CRC-64-AVRO schema fingerprint and decoded Datum.
pub fn decode_single_object(
  data : Bytes,
  resolve_schema : (UInt64) -> Schema?,
  registry~ : Map[String, Schema] = Map([]),
  limits~ : DecodeLimits = DecodeLimits::default(),
) -> (UInt64, Datum) raise SchemaError {
  if data.length() < 10 {
    raise DecodeError(
      "single-object payload too short: \{data.length()} bytes (minimum 10)",
    )
  }
  if data[0] != SINGLE_OBJECT_MAGIC_0 || data[1] != SINGLE_OBJECT_MAGIC_1 {
    raise DecodeError(
      "invalid single-object magic bytes: expected [0xC3, 0x01]",
    )
  }
  let fp = @codec.le_bytes_to_u64(data, offset=2) catch {
    e => raise DecodeError(codec_err_msg(e))
  }
  let schema = match resolve_schema(fp) {
    Some(s) => s
    None => raise UnknownType("unknown schema fingerprint: \{fp}")
  }
  let dec = @codec.Decoder::new(data)
  dec.skip_bytes(10) catch {
    e => raise DecodeError(codec_err_msg(e))
  }
  let val = decode_datum_from_with_limits(dec, schema, limits, registry~)
  dec.ensure_eof() catch {
    e => raise DecodeError(codec_err_msg(e))
  }
  (fp, val)
}

///|
fn is_hex_char(c : Int32) -> Bool {
  (c >= 48 && c <= 57) || (c >= 65 && c <= 70) || (c >= 97 && c <= 102)
}

///|
fn is_valid_uuid(s : String) -> Bool {
  if s.length() != 36 {
    return false
  }
  for i in 0..<36 {
    let c = s[i].to_int()
    if i == 8 || i == 13 || i == 18 || i == 23 {
      if c != 45 {
        return false
      }
    } else if !is_hex_char(c) {
      return false
    }
  }
  true
}

///|
fn decimal_bytes_fit_precision(raw : Bytes, precision : Int32) -> Bool {
  if raw.length() == 0 || precision <= 0 {
    return false
  }
  // Convert big-endian two's complement magnitude into base-10^9 limbs or count digits.
  // Simple exact check: strip sign-extension bytes, compute magnitude bytes, then repeatedly divide by 10.
  let is_neg = (raw[0].to_int() & 0x80) != 0
  let mag : FixedArray[Int32] = FixedArray::make(raw.length(), 0)
  if is_neg {
    let mut carry = 1
    let mut i = raw.length() - 1
    while i >= 0 {
      let inv = (raw[i].to_int() ^ 0xFF) + carry
      mag[i] = inv & 0xFF
      carry = inv >> 8
      i -= 1
    }
    // If carry is still 1 (i.e. -2^(8*n-1)), handle extra bit below
    if carry != 0 {
      let ext : FixedArray[Int32] = FixedArray::make(raw.length() + 1, 0)
      ext[0] = carry
      for j in 0..<raw.length() {
        ext[j + 1] = mag[j]
      }
      return count_decimal_digits(ext) <= precision
    }
  } else {
    for i in 0..<raw.length() {
      mag[i] = raw[i].to_int()
    }
  }
  count_decimal_digits(mag) <= precision
}

///|
fn count_decimal_digits(mag : FixedArray[Int32]) -> Int32 {
  let work : FixedArray[Int32] = FixedArray::make(mag.length(), 0)
  for i in 0..<mag.length() {
    work[i] = mag[i]
  }
  let mut digits = 0
  while true {
    let mut all_zero = true
    let mut rem = 0
    for i in 0..<work.length() {
      let cur = (rem << 8) | work[i]
      let q = cur / 10
      rem = cur % 10
      work[i] = q
      if q != 0 {
        all_zero = false
      }
    }
    digits += 1
    if all_zero {
      break
    }
  }
  digits
}

///|
/// Validates that a Datum satisfies all Apache Avro 1.12.0 LogicalType constraints
/// declared anywhere in the schema (recursing into records, arrays, maps, and unions).
pub fn validate_logical_datum(
  schema : Schema,
  datum : Datum,
  registry~ : Map[String, Schema] = Map([]),
) -> Unit raise SchemaError {
  let s = resolve_ref(schema, registry)
  match s {
    Logical(lt, inner) =>
      match (lt, datum) {
        (Date, Datum::Int(_)) => ()
        (TimeMillis, Datum::Int(v)) =>
          if v < 0 || v >= 86_400_000 {
            raise EncodeError(
              "time-millis value \{v} out of range [0, 86400000)",
            )
          }
        (TimeMicros, Datum::Long(v)) =>
          if v < 0L || v >= 86_400_000_000L {
            raise EncodeError(
              "time-micros value \{v} out of range [0, 86400000000)",
            )
          }
        (TimestampMillis, Datum::Long(_))
        | (TimestampMicros, Datum::Long(_))
        | (LocalTimestampMillis, Datum::Long(_))
        | (LocalTimestampMicros, Datum::Long(_)) => ()
        (Uuid, Datum::String(str)) =>
          if !is_valid_uuid(str) {
            raise EncodeError("invalid RFC 4122 uuid string: \{str}")
          }
        (Duration, Datum::Fixed(b)) =>
          if b.length() != 12 {
            raise EncodeError(
              "duration fixed length \{b.length()} != required 12",
            )
          }
        (Decimal(precision, scale), Datum::Bytes(b)) => {
          if precision <= 0 || scale < 0 || scale > precision {
            raise InvalidSchema(
              "invalid decimal(precision=\{precision}, scale=\{scale})",
            )
          }
          if !decimal_bytes_fit_precision(b, precision) {
            raise EncodeError(
              "decimal bytes value exceeds precision \{precision}",
            )
          }
        }
        (Decimal(precision, scale), Datum::Fixed(b)) => {
          if precision <= 0 || scale < 0 || scale > precision {
            raise InvalidSchema(
              "invalid decimal(precision=\{precision}, scale=\{scale})",
            )
          }
          match unwrap_logical(inner) {
            Fixed(f) =>
              if b.length() != f.size {
                raise EncodeError(
                  "decimal fixed length \{b.length()} != expected \{f.size}",
                )
              }
            _ => ()
          }
          if !decimal_bytes_fit_precision(b, precision) {
            raise EncodeError(
              "decimal fixed value exceeds precision \{precision}",
            )
          }
        }
        _ => raise EncodeError("datum does not match declared logical type")
      }
    Array(item_schema) =>
      match datum {
        Datum::Array(items) =>
          for item in items {
            validate_logical_datum(item_schema, item, registry~)
          }
        _ => raise EncodeError("expected Array datum")
      }
    Map(val_schema) =>
      match datum {
        Datum::Map(entries) =>
          for _, v in entries {
            validate_logical_datum(val_schema, v, registry~)
          }
        _ => raise EncodeError("expected Map datum")
      }
    Record(r) =>
      match datum {
        Datum::Record(fields) =>
          for f in r.fields {
            match fields.get(f.name) {
              Some(v) => validate_logical_datum(f.schema, v, registry~)
              None =>
                raise EncodeError(
                  "missing field '\{f.name}' in record \{r.fullname}",
                )
            }
          }
        _ => raise EncodeError("expected Record datum")
      }
    Union(branches) =>
      match datum {
        Datum::Union(idx, inner) => {
          if idx < 0 || idx >= branches.length() {
            raise EncodeError("union index \{idx} out of range")
          }
          validate_logical_datum(branches[idx], inner, registry~)
        }
        _ => raise EncodeError("expected Union datum")
      }
    _ => ()
  }
}

///|
fn bytes_to_iso8859_1_string(b : Bytes) -> String {
  let buf = StringBuilder(capacity=b.length())
  for i in 0..<b.length() {
    buf.write_char(b[i].to_int().unsafe_to_char())
  }
  buf.to_string()
}

///|
fn json_union_tag(
  branch : Schema,
  registry : Map[String, Schema],
) -> String raise SchemaError {
  match resolve_wire(branch, registry) {
    Null => "null"
    Boolean => "boolean"
    Int => "int"
    Long => "long"
    Float => "float"
    Double => "double"
    Bytes => "bytes"
    String => "string"
    Array(_) => "array"
    Map(_) => "map"
    Record(r) => r.fullname
    Enum(e) => e.fullname
    Fixed(f) => f.fullname
    NamedRef(n) => n
    Union(_) => raise InvalidSchema("nested unions are not allowed")
    Logical(_, inner) => json_union_tag(inner, registry)
  }
}

///|
/// Encodes a Datum into Apache Avro 1.12.0 JSON encoding (including tagged unions).
pub fn datum_to_json(
  schema : Schema,
  datum : Datum,
  registry~ : Map[String, Schema] = Map([]),
) -> Json raise SchemaError {
  let s = resolve_wire(schema, registry)
  match (s, datum) {
    (Null, Datum::Null) => Json::null()
    (Boolean, Datum::Boolean(b)) => Json::boolean(b)
    (Int, Datum::Int(v)) => Json::number(v.to_double())
    (Long, Datum::Long(v)) => Json::number(v.to_double())
    (Float, Datum::Float(v)) => Json::number(v.to_double())
    (Double, Datum::Double(v)) => Json::number(v)
    (Bytes, Datum::Bytes(b)) => Json::string(bytes_to_iso8859_1_string(b))
    (String, Datum::String(str)) => Json::string(str)
    (Fixed(f), Datum::Fixed(b)) => {
      if b.length() != f.size {
        raise EncodeError(
          "fixed length \{b.length()} != expected \{f.size} for \{f.fullname}",
        )
      }
      Json::string(bytes_to_iso8859_1_string(b))
    }
    (Enum(e), Datum::Enum(sym)) => {
      if !e.symbols.contains(sym) {
        raise EncodeError("unknown enum symbol '\{sym}' for \{e.fullname}")
      }
      Json::string(sym)
    }
    (Array(item_schema), Datum::Array(items)) => {
      let arr : Array[Json] = []
      for item in items {
        arr.push(datum_to_json(item_schema, item, registry~))
      }
      Json::array(arr)
    }
    (Map(val_schema), Datum::Map(entries)) => {
      let obj : Map[String, Json] = Map([])
      for k, v in entries {
        obj[k] = datum_to_json(val_schema, v, registry~)
      }
      Json::object(obj)
    }
    (Record(r), Datum::Record(fields)) => {
      let obj : Map[String, Json] = Map([])
      for f in r.fields {
        match fields.get(f.name) {
          Some(v) => obj[f.name] = datum_to_json(f.schema, v, registry~)
          None =>
            raise EncodeError(
              "missing field '\{f.name}' for record \{r.fullname}",
            )
        }
      }
      Json::object(obj)
    }
    (Union(branches), Datum::Union(idx, inner)) => {
      if idx < 0 || idx >= branches.length() {
        raise EncodeError("union index \{idx} out of range")
      }
      let branch = resolve_wire(branches[idx], registry)
      match (branch, inner) {
        (Null, Datum::Null) => Json::null()
        _ => {
          let tag = json_union_tag(branch, registry)
          let obj : Map[String, Json] = Map([])
          obj[tag] = datum_to_json(branch, inner, registry~)
          Json::object(obj)
        }
      }
    }
    _ => raise EncodeError("datum does not match schema for JSON encoding")
  }
}

///|
/// Decodes an Apache Avro 1.12.0 JSON-encoded datum (including tagged unions) into a Datum.
pub fn datum_from_json(
  schema : Schema,
  j : Json,
  registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let s = resolve_wire(schema, registry)
  match (s, j) {
    (Null, Json::Null) => Datum::Null
    (Boolean, Json::True) => Datum::Boolean(true)
    (Boolean, Json::False) => Datum::Boolean(false)
    (Int, Json::Number(n, ..)) => Datum::Int(n.to_int())
    (Long, Json::Number(n, ..)) => Datum::Long(n.to_int64())
    (Float, Json::Number(n, ..)) => Datum::Float(Float::from_double(n))
    (Double, Json::Number(n, ..)) => Datum::Double(n)
    (Bytes, Json::String(str)) => Datum::Bytes(iso8859_1_string_to_bytes(str))
    (String, Json::String(str)) => Datum::String(str)
    (Fixed(f), Json::String(str)) => {
      let b = iso8859_1_string_to_bytes(str)
      if b.length() != f.size {
        raise DecodeError(
          "fixed JSON length \{b.length()} != expected \{f.size}",
        )
      }
      Datum::Fixed(b)
    }
    (Enum(e), Json::String(sym)) => {
      if !e.symbols.contains(sym) {
        raise DecodeError("unknown enum symbol '\{sym}' for \{e.fullname}")
      }
      Datum::Enum(sym)
    }
    (Array(item_schema), Json::Array(arr)) => {
      let out : Array[Datum] = []
      for item in arr {
        out.push(datum_from_json(item_schema, item, registry~))
      }
      Datum::Array(out)
    }
    (Map(val_schema), Json::Object(obj)) => {
      let out : Map[String, Datum] = Map([])
      for k, v in obj {
        out[k] = datum_from_json(val_schema, v, registry~)
      }
      Datum::Map(out)
    }
    (Record(r), Json::Object(obj)) => {
      let out : Map[String, Datum] = Map([])
      for f in r.fields {
        match obj.get(f.name) {
          Some(fv) => out[f.name] = datum_from_json(f.schema, fv, registry~)
          None =>
            raise DecodeError(
              "missing field '\{f.name}' in JSON record \{r.fullname}",
            )
        }
      }
      Datum::Record(out)
    }
    (Union(branches), Json::Null) => {
      for i in 0..<branches.length() {
        if resolve_wire(branches[i], registry) == Null {
          return Datum::Union(i, Datum::Null)
        }
      }
      raise DecodeError(
        "null JSON value not allowed in union without null branch",
      )
    }
    (Union(branches), Json::Object(obj)) => {
      if obj.length() != 1 {
        raise DecodeError(
          "Avro JSON union object must have exactly 1 type tag entry",
        )
      }
      for tag, inner_json in obj {
        for i in 0..<branches.length() {
          let branch = resolve_wire(branches[i], registry)
          if json_union_tag(branch, registry) == tag {
            let inner = datum_from_json(branch, inner_json, registry~)
            return Datum::Union(i, inner)
          }
        }
        raise DecodeError("unknown union branch tag '\{tag}'")
      }
      raise DecodeError("empty union object")
    }
    _ => raise DecodeError("JSON value does not match Avro schema")
  }
}
