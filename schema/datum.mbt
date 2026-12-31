///|
fn codec_err_msg(e : @codec.CodecError) -> String {
  match e {
    @codec.UnexpectedEof(m) => "unexpected EOF: \{m}"
    @codec.InvalidVarint(m) => "invalid varint: \{m}"
    @codec.NegativeLength(n) => "negative length: \{n}"
    @codec.InvalidBoolean(b) => "invalid boolean byte: \{b}"
    @codec.InvalidUtf8(m) => "invalid UTF-8: \{m}"
    @codec.TrailingBytes(n) => "trailing bytes: \{n}"
    @codec.LengthOverflow(n) => "length overflow: \{n}"
  }
}

///|
/// A generic Avro data value.
/// Enums store their symbol name, records map field names to values, and unions store
/// the zero-based branch index together with the selected branch value.
#derive(Eq, Debug)
pub(all) enum Datum {
  Null
  Boolean(Bool)
  Int(Int32)
  Long(Int64)
  Float(Float)
  Double(Double)
  Bytes(Bytes)
  String(String)
  Record(Map[String, Datum])
  Enum(String)
  Array(Array[Datum])
  Map(Map[String, Datum])
  Union(Int32, Datum)
  Fixed(Bytes)
}

///|
/// Configurable safety bounds for Avro binary decoding to guard against
/// malformed or adversarial payloads.
#derive(Eq, Debug)
pub(all) struct DecodeLimits {
  max_nesting_depth : Int32
  max_collection_items : Int32
  max_bytes_length : Int32
}

///|
/// Returns conservative default decoding limits (depth 64, 1M items, 16 MiB bytes).
pub fn DecodeLimits::default() -> DecodeLimits {
  {
    max_nesting_depth: 64,
    max_collection_items: 1_000_000,
    max_bytes_length: 16 * 1024 * 1024,
  }
}

///|
/// Returns relaxed decoding limits for trusted large payloads.
pub fn DecodeLimits::unlimited() -> DecodeLimits {
  {
    max_nesting_depth: 1024,
    max_collection_items: 10_000_000,
    max_bytes_length: 256 * 1024 * 1024,
  }
}

///|
fn resolve_wire(
  schema : Schema,
  registry : Map[String, Schema],
) -> Schema raise SchemaError {
  unwrap_logical(resolve_ref(unwrap_logical(schema), registry))
}

///|
fn iso8859_1_string_to_bytes(s : String) -> Bytes raise SchemaError {
  let out : FixedArray[Byte] = FixedArray::make(s.length(), b'\x00')
  for i in 0..<s.length() {
    let code = s[i].to_int()
    if code < 0 || code > 255 {
      raise InvalidDefault("bytes/fixed default contains code point > 255")
    }
    out[i] = code.to_byte()
  }
  Bytes::from_array(out)
}

///|
/// Converts an Avro field's JSON default value into a `Datum` for the given schema.
/// Union defaults use the first branch; bytes and fixed defaults map each character
/// in the range U+0000 through U+00FF to one byte.
pub fn json_default_to_datum(
  schema : Schema,
  j : Json,
  registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let s = resolve_wire(schema, registry)
  match (s, j) {
    (Schema::Null, Json::Null) => Datum::Null
    (Schema::Boolean, Json::True) => Datum::Boolean(true)
    (Schema::Boolean, Json::False) => Datum::Boolean(false)
    (Schema::Int, Json::Number(n, ..)) => Datum::Int(n.to_int())
    (Schema::Long, Json::Number(n, ..)) => Datum::Long(n.to_int64())
    (Schema::Float, Json::Number(n, ..)) => Datum::Float(Float::from_double(n))
    (Schema::Double, Json::Number(n, ..)) => Datum::Double(n)
    (Schema::Bytes, Json::String(str)) =>
      Datum::Bytes(iso8859_1_string_to_bytes(str))
    (Schema::String, Json::String(str)) => Datum::String(str)
    (Schema::Fixed(f), Json::String(str)) => {
      let b = iso8859_1_string_to_bytes(str)
      if b.length() != f.size {
        raise InvalidDefault(
          "fixed default length \{b.length()} != expected \{f.size}",
        )
      }
      Datum::Fixed(b)
    }
    (Schema::Enum(e), Json::String(sym)) => {
      if !e.symbols.contains(sym) {
        raise InvalidDefault("unknown enum default symbol: \{sym}")
      }
      Datum::Enum(sym)
    }
    (Schema::Array(item_schema), Json::Array(arr)) => {
      let out : Array[Datum] = []
      for item in arr {
        out.push(json_default_to_datum(item_schema, item, registry~))
      }
      Datum::Array(out)
    }
    (Schema::Map(val_schema), Json::Object(obj)) => {
      let out : Map[String, Datum] = Map([])
      for k, v in obj {
        out[k] = json_default_to_datum(val_schema, v, registry~)
      }
      Datum::Map(out)
    }
    (Schema::Record(r), Json::Object(obj)) => {
      let out : Map[String, Datum] = Map([])
      for f in r.fields {
        match obj.get(f.name) {
          Some(fv) =>
            out[f.name] = json_default_to_datum(f.schema, fv, registry~)
          None =>
            match f.default_value {
              Some(dv) =>
                out[f.name] = json_default_to_datum(f.schema, dv, registry~)
              None =>
                raise InvalidDefault(
                  "missing field '\{f.name}' in record default for \{r.fullname}",
                )
            }
        }
      }
      Datum::Record(out)
    }
    (Schema::Union(branches), _) => {
      if branches.length() == 0 {
        raise InvalidDefault("empty union")
      }
      // Avro spec: union default values correspond to the first schema in the union.
      let inner = json_default_to_datum(branches[0], j, registry~)
      Datum::Union(0, inner)
    }
    _ => raise InvalidDefault("default JSON does not match schema")
  }
}

///|
/// Appends the Avro binary encoding of `datum` to `enc` according to `schema`,
/// resolving named references through `registry`.
pub fn encode_datum_into(
  enc : @codec.Encoder,
  schema : Schema,
  datum : Datum,
  registry~ : Map[String, Schema] = Map([]),
) -> Unit raise SchemaError {
  let s = resolve_wire(schema, registry)
  match (s, datum) {
    (Schema::Null, Datum::Null) => enc.write_null()
    (Schema::Boolean, Datum::Boolean(b)) => enc.write_bool(b)
    (Schema::Int, Datum::Int(v)) => enc.write_int(v)
    (Schema::Long, Datum::Long(v)) => enc.write_long(v)
    (Schema::Float, Datum::Float(v)) => enc.write_float(v)
    (Schema::Double, Datum::Double(v)) => enc.write_double(v)
    (Schema::Bytes, Datum::Bytes(v)) => enc.write_bytes(v)
    (Schema::String, Datum::String(v)) => enc.write_string(v)
    (Schema::Fixed(f), Datum::Fixed(v)) => {
      if v.length() != f.size {
        raise EncodeError(
          "fixed '\{f.fullname}' expects \{f.size} bytes, got \{v.length()}",
        )
      }
      enc.write_fixed(v)
    }
    (Schema::Enum(e), Datum::Enum(sym)) => {
      let mut idx = -1
      for i in 0..<e.symbols.length() {
        if e.symbols[i] == sym {
          idx = i
          break
        }
      }
      if idx < 0 {
        raise EncodeError("unknown enum symbol '\{sym}' for \{e.fullname}")
      }
      enc.write_int(idx)
    }
    (Schema::Array(item_schema), Datum::Array(items)) => {
      if items.length() > 0 {
        enc.write_long(items.length().to_int64())
        for item in items {
          encode_datum_into(enc, item_schema, item, registry~)
        }
      }
      enc.write_long(0L)
    }
    (Schema::Map(val_schema), Datum::Map(entries)) => {
      if entries.length() > 0 {
        enc.write_long(entries.length().to_int64())
        for k, v in entries {
          enc.write_string(k)
          encode_datum_into(enc, val_schema, v, registry~)
        }
      }
      enc.write_long(0L)
    }
    (Schema::Record(r), Datum::Record(fields)) =>
      for f in r.fields {
        match fields.get(f.name) {
          Some(v) => encode_datum_into(enc, f.schema, v, registry~)
          None =>
            match f.default_value {
              Some(dv) => {
                let d = json_default_to_datum(f.schema, dv, registry~)
                encode_datum_into(enc, f.schema, d, registry~)
              }
              None =>
                raise EncodeError(
                  "missing required field '\{f.name}' for record \{r.fullname}",
                )
            }
        }
      }
    (Schema::Union(branches), Datum::Union(idx, inner)) => {
      if idx < 0 || idx >= branches.length() {
        raise EncodeError("union branch index \{idx} out of bounds")
      }
      enc.write_long(idx.to_int64())
      encode_datum_into(enc, branches[idx], inner, registry~)
    }
    _ => raise EncodeError("datum does not match schema")
  }
}

///|
/// Encodes a single datum as Avro binary data and returns the resulting bytes.
pub fn encode_datum(
  schema : Schema,
  datum : Datum,
  registry~ : Map[String, Schema] = Map([]),
) -> Bytes raise SchemaError {
  let enc = @codec.Encoder::new()
  encode_datum_into(enc, schema, datum, registry~)
  enc.to_bytes()
}

///|
/// Decodes one datum from the current decoder position, leaving any following data unread.
pub fn decode_datum_from(
  dec : @codec.Decoder,
  schema : Schema,
  registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let s = resolve_wire(schema, registry)
  match s {
    Null => {
      dec.read_null()
      Datum::Null
    }
    Boolean => {
      let b = dec.read_bool() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Boolean(b)
    }
    Int => {
      let v = dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Int(v)
    }
    Long => {
      let v = dec.read_long() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Long(v)
    }
    Float => {
      let v = dec.read_float() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Float(v)
    }
    Double => {
      let v = dec.read_double() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Double(v)
    }
    Bytes => {
      let v = dec.read_bytes() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Bytes(v)
    }
    String => {
      let v = dec.read_string() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::String(v)
    }
    Fixed(f) => {
      let v = dec.read_fixed(f.size) catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Fixed(v)
    }
    Enum(e) => {
      let idx = dec.read_int() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx < 0 || idx >= e.symbols.length() {
        raise DecodeError("enum index \{idx} out of range for \{e.fullname}")
      }
      Datum::Enum(e.symbols[idx])
    }
    Array(item_schema) => {
      let items : Array[Datum] = []
      while true {
        let count = dec.read_long() catch {
          e => raise DecodeError(codec_err_msg(e))
        }
        if count == 0L {
          break
        }
        let (block_count, expected_end) = if count < 0L {
          if count == -9223372036854775808L {
            raise DecodeError("array block count overflow")
          }
          let byte_size = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if byte_size < 0L || byte_size > dec.remaining().to_int64() {
            raise DecodeError("invalid array block byte size: \{byte_size}")
          }
          (-count, Some(dec.position() + byte_size.to_int()))
        } else {
          (count, None)
        }
        if block_count > 10000000L {
          raise DecodeError("array block count too large: \{block_count}")
        }
        for _ in 0..<block_count.to_int() {
          items.push(decode_datum_from(dec, item_schema, registry~))
        }
        match expected_end {
          Some(end_pos) =>
            if dec.position() != end_pos {
              raise DecodeError(
                "array block byte size mismatch: at \{dec.position()}, expected \{end_pos}",
              )
            }
          None => ()
        }
      }
      Datum::Array(items)
    }
    Map(val_schema) => {
      let entries : Map[String, Datum] = Map([])
      while true {
        let count = dec.read_long() catch {
          e => raise DecodeError(codec_err_msg(e))
        }
        if count == 0L {
          break
        }
        let (block_count, expected_end) = if count < 0L {
          if count == -9223372036854775808L {
            raise DecodeError("map block count overflow")
          }
          let byte_size = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if byte_size < 0L || byte_size > dec.remaining().to_int64() {
            raise DecodeError("invalid map block byte size: \{byte_size}")
          }
          (-count, Some(dec.position() + byte_size.to_int()))
        } else {
          (count, None)
        }
        if block_count > 10000000L {
          raise DecodeError("map block count too large: \{block_count}")
        }
        for _ in 0..<block_count.to_int() {
          let k = dec.read_string() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          let v = decode_datum_from(dec, val_schema, registry~)
          entries[k] = v
        }
        match expected_end {
          Some(end_pos) =>
            if dec.position() != end_pos {
              raise DecodeError(
                "map block byte size mismatch: at \{dec.position()}, expected \{end_pos}",
              )
            }
          None => ()
        }
      }
      Datum::Map(entries)
    }
    Record(r) => {
      let fields : Map[String, Datum] = Map([])
      for f in r.fields {
        fields[f.name] = decode_datum_from(dec, f.schema, registry~)
      }
      Datum::Record(fields)
    }
    Union(branches) => {
      let idx64 = dec.read_long() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx64 < 0L || idx64 >= branches.length().to_int64() {
        raise DecodeError("union branch index \{idx64} out of range")
      }
      let idx = idx64.to_int()
      let inner = decode_datum_from(dec, branches[idx], registry~)
      Datum::Union(idx, inner)
    }
    NamedRef(n) => raise UnknownType(n)
    Logical(_, inner) => decode_datum_from(dec, inner, registry~)
  }
}

///|
/// Decodes a single datum from `data` and raises a decoding error if trailing bytes remain.
pub fn decode_datum(
  schema : Schema,
  data : Bytes,
  registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let dec = @codec.Decoder::new(data)
  let val = decode_datum_from(dec, schema, registry~)
  dec.ensure_eof() catch {
    e => raise DecodeError(codec_err_msg(e))
  }
  val
}

///|
/// Advances the decoder past one encoded datum without returning its value.
pub fn skip_datum(
  dec : @codec.Decoder,
  schema : Schema,
  registry~ : Map[String, Schema] = Map([]),
) -> Unit raise SchemaError {
  let s = resolve_wire(schema, registry)
  match s {
    Null => ()
    Boolean =>
      ignore(dec.read_bool() catch { e => raise DecodeError(codec_err_msg(e)) })
    Int =>
      ignore(dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) })
    Long =>
      ignore(dec.read_long() catch { e => raise DecodeError(codec_err_msg(e)) })
    Float =>
      ignore(
        dec.read_float() catch {
          e => raise DecodeError(codec_err_msg(e))
        },
      )
    Double =>
      ignore(
        dec.read_double() catch {
          e => raise DecodeError(codec_err_msg(e))
        },
      )
    Bytes | String =>
      ignore(
        dec.read_bytes() catch {
          e => raise DecodeError(codec_err_msg(e))
        },
      )
    Fixed(f) =>
      dec.skip_bytes(f.size) catch {
        e => raise DecodeError(codec_err_msg(e))
      }
    Enum(e) => {
      let idx = dec.read_int() catch {
        err => raise DecodeError(codec_err_msg(err))
      }
      if idx < 0 || idx >= e.symbols.length() {
        raise DecodeError("enum index \{idx} out of range while skipping")
      }
    }
    Array(item_schema) =>
      while true {
        let count = dec.read_long() catch {
          e => raise DecodeError(codec_err_msg(e))
        }
        if count == 0L {
          break
        }
        if count < 0L {
          let byte_size = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if byte_size < 0L || byte_size > dec.remaining().to_int64() {
            raise DecodeError("invalid negative array block byte size")
          }
          dec.skip_bytes(byte_size.to_int()) catch {
            e => raise DecodeError(codec_err_msg(e))
          }
        } else {
          for _ in 0..<count.to_int() {
            skip_datum(dec, item_schema, registry~)
          }
        }
      }
    Map(val_schema) =>
      while true {
        let count = dec.read_long() catch {
          e => raise DecodeError(codec_err_msg(e))
        }
        if count == 0L {
          break
        }
        if count < 0L {
          let byte_size = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if byte_size < 0L || byte_size > dec.remaining().to_int64() {
            raise DecodeError("invalid negative map block byte size")
          }
          dec.skip_bytes(byte_size.to_int()) catch {
            e => raise DecodeError(codec_err_msg(e))
          }
        } else {
          for _ in 0..<count.to_int() {
            ignore(
              dec.read_bytes() catch {
                e => raise DecodeError(codec_err_msg(e))
              },
            )
            skip_datum(dec, val_schema, registry~)
          }
        }
      }
    Record(r) =>
      for f in r.fields {
        skip_datum(dec, f.schema, registry~)
      }
    Union(branches) => {
      let idx64 = dec.read_long() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx64 < 0L || idx64 >= branches.length().to_int64() {
        raise DecodeError(
          "union branch index \{idx64} out of range while skipping",
        )
      }
      skip_datum(dec, branches[idx64.to_int()], registry~)
    }
    NamedRef(n) => raise UnknownType(n)
    Logical(_, inner) => skip_datum(dec, inner, registry~)
  }
}

///|
/// Decodes UTF-8 bytes into a string, raising `ResolutionError` for malformed UTF-8.
pub fn utf8_bytes_to_string(b : Bytes) -> String raise SchemaError {
  @utf8.decode(b) catch {
    _ => raise ResolutionError("bytes value is not valid UTF-8")
  }
}

///|
/// Encodes a string as UTF-8 bytes.
pub fn string_to_utf8_bytes(s : String) -> Bytes {
  @utf8.encode(s)
}

///|
fn decode_datum_limited_inner(
  dec : @codec.Decoder,
  schema : Schema,
  limits : DecodeLimits,
  depth : Int32,
  registry : Map[String, Schema],
) -> Datum raise SchemaError {
  if depth > limits.max_nesting_depth {
    raise DecodeError(
      "nesting depth \{depth} exceeds limit \{limits.max_nesting_depth}",
    )
  }
  let s = resolve_wire(schema, registry)
  match s {
    Null => {
      dec.read_null()
      Datum::Null
    }
    Boolean => {
      let b = dec.read_bool() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Boolean(b)
    }
    Int => {
      let v = dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Int(v)
    }
    Long => {
      let v = dec.read_long() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Long(v)
    }
    Float => {
      let v = dec.read_float() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Float(v)
    }
    Double => {
      let v = dec.read_double() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Double(v)
    }
    Bytes => {
      let len = dec.read_long() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if len < 0L {
        raise DecodeError("negative bytes length: \{len}")
      }
      if len > limits.max_bytes_length.to_int64() {
        raise DecodeError(
          "bytes length \{len} exceeds limit \{limits.max_bytes_length}",
        )
      }
      let v = dec.read_fixed(len.to_int()) catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Bytes(v)
    }
    String => {
      let len = dec.read_long() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if len < 0L {
        raise DecodeError("negative string length: \{len}")
      }
      if len > limits.max_bytes_length.to_int64() {
        raise DecodeError(
          "string length \{len} exceeds limit \{limits.max_bytes_length}",
        )
      }
      let raw = dec.read_fixed(len.to_int()) catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      let str = @utf8.decode(raw) catch {
        _ => raise DecodeError("invalid UTF-8 sequence in string")
      }
      Datum::String(str)
    }
    Fixed(f) => {
      if f.size > limits.max_bytes_length {
        raise DecodeError(
          "fixed size \{f.size} exceeds limit \{limits.max_bytes_length}",
        )
      }
      let v = dec.read_fixed(f.size) catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Fixed(v)
    }
    Enum(e) => {
      let idx = dec.read_int() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx < 0 || idx >= e.symbols.length() {
        raise DecodeError("enum index \{idx} out of range for \{e.fullname}")
      }
      Datum::Enum(e.symbols[idx])
    }
    Array(item_schema) => {
      let items : Array[Datum] = []
      while true {
        let count = dec.read_long() catch {
          e => raise DecodeError(codec_err_msg(e))
        }
        if count == 0L {
          break
        }
        let (block_count, expected_end) = if count < 0L {
          if count == -9223372036854775808L {
            raise DecodeError("array block count overflow")
          }
          let byte_size = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if byte_size < 0L || byte_size > dec.remaining().to_int64() {
            raise DecodeError("invalid array block byte size: \{byte_size}")
          }
          (-count, Some(dec.position() + byte_size.to_int()))
        } else {
          (count, None)
        }
        if block_count > limits.max_collection_items.to_int64() ||
          items.length().to_int64() + block_count >
          limits.max_collection_items.to_int64() {
          raise DecodeError(
            "array item count exceeds limit \{limits.max_collection_items}",
          )
        }
        for _ in 0..<block_count.to_int() {
          items.push(
            decode_datum_limited_inner(
              dec,
              item_schema,
              limits,
              depth + 1,
              registry,
            ),
          )
        }
        match expected_end {
          Some(end_pos) =>
            if dec.position() != end_pos {
              raise DecodeError(
                "array block byte size mismatch: at \{dec.position()}, expected \{end_pos}",
              )
            }
          None => ()
        }
      }
      Datum::Array(items)
    }
    Map(val_schema) => {
      let entries : Map[String, Datum] = Map([])
      let mut total_items : Int64 = 0L
      while true {
        let count = dec.read_long() catch {
          e => raise DecodeError(codec_err_msg(e))
        }
        if count == 0L {
          break
        }
        let (block_count, expected_end) = if count < 0L {
          if count == -9223372036854775808L {
            raise DecodeError("map block count overflow")
          }
          let byte_size = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if byte_size < 0L || byte_size > dec.remaining().to_int64() {
            raise DecodeError("invalid map block byte size: \{byte_size}")
          }
          (-count, Some(dec.position() + byte_size.to_int()))
        } else {
          (count, None)
        }
        if block_count > limits.max_collection_items.to_int64() ||
          total_items + block_count > limits.max_collection_items.to_int64() {
          raise DecodeError(
            "map entry count exceeds limit \{limits.max_collection_items}",
          )
        }
        total_items += block_count
        for _ in 0..<block_count.to_int() {
          let k_len = dec.read_long() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          if k_len < 0L || k_len > limits.max_bytes_length.to_int64() {
            raise DecodeError("map key length \{k_len} out of bounds")
          }
          let k_raw = dec.read_fixed(k_len.to_int()) catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          let k = @utf8.decode(k_raw) catch {
            _ => raise DecodeError("invalid UTF-8 in map key")
          }
          let v = decode_datum_limited_inner(
            dec,
            val_schema,
            limits,
            depth + 1,
            registry,
          )
          entries[k] = v
        }
        match expected_end {
          Some(end_pos) =>
            if dec.position() != end_pos {
              raise DecodeError(
                "map block byte size mismatch: at \{dec.position()}, expected \{end_pos}",
              )
            }
          None => ()
        }
      }
      Datum::Map(entries)
    }
    Record(r) => {
      let fields : Map[String, Datum] = Map([])
      for f in r.fields {
        fields[f.name] = decode_datum_limited_inner(
          dec,
          f.schema,
          limits,
          depth + 1,
          registry,
        )
      }
      Datum::Record(fields)
    }
    Union(branches) => {
      let idx64 = dec.read_long() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx64 < 0L || idx64 >= branches.length().to_int64() {
        raise DecodeError("union branch index \{idx64} out of range")
      }
      let idx = idx64.to_int()
      let inner = decode_datum_limited_inner(
        dec,
        branches[idx],
        limits,
        depth + 1,
        registry,
      )
      Datum::Union(idx, inner)
    }
    NamedRef(n) => raise UnknownType(n)
    Logical(_, inner) =>
      decode_datum_limited_inner(dec, inner, limits, depth, registry)
  }
}

///|
/// Decodes an Avro datum from a streaming Decoder while enforcing DecodeLimits.
pub fn decode_datum_from_with_limits(
  dec : @codec.Decoder,
  schema : Schema,
  limits : DecodeLimits,
  registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  decode_datum_limited_inner(dec, schema, limits, 0, registry)
}

///|
/// Decodes a complete Avro binary datum while enforcing DecodeLimits.
pub fn decode_datum_with_limits(
  schema : Schema,
  data : Bytes,
  limits : DecodeLimits,
  registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let dec = @codec.Decoder::new(data)
  let val = decode_datum_from_with_limits(dec, schema, limits, registry~)
  dec.ensure_eof() catch {
    e => raise DecodeError(codec_err_msg(e))
  }
  val
}
