///|
fn named_matches(
  writer_name : String,
  writer_full : String,
  reader_name : String,
  reader_ns : String?,
  reader_aliases : Array[String],
) -> Bool {
  if writer_name == reader_name {
    return true
  }
  for alias_name in reader_aliases {
    let alias_unqual = unqualified_name(alias_name)
    if alias_unqual == writer_name || alias_name == writer_full {
      return true
    }
    match reader_ns {
      Some(ns) =>
        if !alias_name.contains(".") && "\{ns}.\{alias_name}" == writer_full {
          return true
        }
      None => ()
    }
  }
  false
}

///|
fn schemas_exact_match(
  writer : Schema,
  reader : Schema,
  writer_registry : Map[String, Schema],
  reader_registry : Map[String, Schema],
) -> Bool raise SchemaError {
  let w = resolve_wire(writer, writer_registry)
  let r = resolve_wire(reader, reader_registry)
  match (w, r) {
    (Schema::Null, Schema::Null) => true
    (Schema::Boolean, Schema::Boolean) => true
    (Schema::Int, Schema::Int) => true
    (Schema::Long, Schema::Long) => true
    (Schema::Float, Schema::Float) => true
    (Schema::Double, Schema::Double) => true
    (Schema::Bytes, Schema::Bytes) => true
    (Schema::String, Schema::String) => true
    (Schema::Array(wi), Schema::Array(ri)) =>
      schemas_match(wi, ri, writer_registry~, reader_registry~)
    (Schema::Map(wv), Schema::Map(rv)) =>
      schemas_match(wv, rv, writer_registry~, reader_registry~)
    (Schema::Enum(we), Schema::Enum(re)) =>
      named_matches(we.name, we.fullname, re.name, re.ns, re.aliases)
    (Schema::Fixed(wf), Schema::Fixed(rf)) =>
      wf.size == rf.size &&
      named_matches(wf.name, wf.fullname, rf.name, rf.ns, rf.aliases)
    (Schema::Record(wr), Schema::Record(rr)) =>
      named_matches(wr.name, wr.fullname, rr.name, rr.ns, rr.aliases)
    _ => false
  }
}

///|
/// Checks whether a reader schema may be used to read data written with a writer schema,
/// including numeric promotions, string/bytes conversions, and named-type aliases.
/// Returns true if either schema resolves to a union; union compatibility is checked
/// per value during decoding. Record field compatibility is likewise deferred to decoding.
pub fn schemas_match(
  writer : Schema,
  reader : Schema,
  writer_registry~ : Map[String, Schema] = Map([]),
  reader_registry~ : Map[String, Schema] = Map([]),
) -> Bool raise SchemaError {
  let w = resolve_wire(writer, writer_registry)
  let r = resolve_wire(reader, reader_registry)
  match (w, r) {
    (Schema::Union(_), _) | (_, Schema::Union(_)) => true
    (Schema::Int, Schema::Long | Schema::Float | Schema::Double) => true
    (Schema::Long, Schema::Float | Schema::Double) => true
    (Schema::Float, Schema::Double) => true
    (Schema::String, Schema::Bytes) => true
    (Schema::Bytes, Schema::String) => true
    _ => schemas_exact_match(w, r, writer_registry, reader_registry)
  }
}

///|
fn find_reader_field_for_writer(
  writer_field_name : String,
  reader_fields : Array[FieldSchema],
) -> FieldSchema? {
  for rf in reader_fields {
    if rf.name == writer_field_name {
      return Some(rf)
    }
  }
  for rf in reader_fields {
    for al in rf.aliases {
      if al == writer_field_name {
        return Some(rf)
      }
    }
  }
  None
}

///|
/// Decodes record fields using the writer schema and resolves them against the reader fields.
/// Matches fields by name or reader alias, skips unmatched writer fields, and fills missing
/// reader fields from their defaults, raising `ResolutionError` when a required field is absent.
pub fn decode_resolved_fields_from(
  dec : @codec.Decoder,
  writer_fields : Array[FieldSchema],
  reader_fields : Array[FieldSchema],
  writer_registry~ : Map[String, Schema] = Map([]),
  reader_registry~ : Map[String, Schema] = Map([]),
) -> Map[String, Datum] raise SchemaError {
  let out : Map[String, Datum] = Map([])
  for wf in writer_fields {
    match find_reader_field_for_writer(wf.name, reader_fields) {
      Some(rf) => {
        let val = decode_resolved_from(
          dec,
          wf.schema,
          rf.schema,
          writer_registry~,
          reader_registry~,
        )
        out[rf.name] = val
      }
      None => skip_datum(dec, wf.schema, registry=writer_registry)
    }
  }
  for rf in reader_fields {
    if !out.contains(rf.name) {
      match rf.default_value {
        Some(dv) =>
          out[rf.name] = json_default_to_datum(
            rf.schema,
            dv,
            registry=reader_registry,
          )
        None =>
          raise ResolutionError(
            "reader field '\{rf.name}' missing from writer and has no default value",
          )
      }
    }
  }
  out
}

///|
/// Decodes one datum written with `writer` from the current decoder position and resolves
/// it into the form expected by `reader`, without requiring the input to end after that datum.
pub fn decode_resolved_from(
  dec : @codec.Decoder,
  writer : Schema,
  reader : Schema,
  writer_registry~ : Map[String, Schema] = Map([]),
  reader_registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let w = resolve_wire(writer, writer_registry)
  let r = resolve_wire(reader, reader_registry)
  // Case 1: writer is a union
  match w {
    Schema::Union(w_branches) => {
      let idx64 = dec.read_long() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx64 < 0L || idx64 >= w_branches.length().to_int64() {
        raise DecodeError("writer union branch index \{idx64} out of range")
      }
      let w_selected = w_branches[idx64.to_int()]
      return decode_resolved_from(
        dec,
        w_selected,
        r,
        writer_registry~,
        reader_registry~,
      )
    }
    _ => ()
  }
  // Case 2: reader is a union (writer is not)
  match r {
    Schema::Union(r_branches) => {
      // First pass: exact match
      for i in 0..<r_branches.length() {
        if schemas_exact_match(
            w,
            r_branches[i],
            writer_registry,
            reader_registry,
          ) {
          let inner = decode_resolved_from(
            dec,
            w,
            r_branches[i],
            writer_registry~,
            reader_registry~,
          )
          return Datum::Union(i, inner)
        }
      }
      // Second pass: promotable match
      for i in 0..<r_branches.length() {
        if schemas_match(w, r_branches[i], writer_registry~, reader_registry~) {
          let inner = decode_resolved_from(
            dec,
            w,
            r_branches[i],
            writer_registry~,
            reader_registry~,
          )
          return Datum::Union(i, inner)
        }
      }
      raise ResolutionError("no matching branch in reader union")
    }
    _ => ()
  }
  // Case 3: neither is union
  match (w, r) {
    (Schema::Null, Schema::Null) => {
      dec.read_null()
      Datum::Null
    }
    (Schema::Boolean, Schema::Boolean) => {
      let b = dec.read_bool() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Boolean(b)
    }
    (Schema::Int, Schema::Int) => {
      let v = dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Int(v)
    }
    (Schema::Int, Schema::Long) => {
      let v = dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Long(v.to_int64())
    }
    (Schema::Int, Schema::Float) => {
      let v = dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Float(Float::from_int(v))
    }
    (Schema::Int, Schema::Double) => {
      let v = dec.read_int() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Double(v.to_double())
    }
    (Schema::Long, Schema::Long) => {
      let v = dec.read_long() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Long(v)
    }
    (Schema::Long, Schema::Float) => {
      let v = dec.read_long() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Float(Float::from_int64(v))
    }
    (Schema::Long, Schema::Double) => {
      let v = dec.read_long() catch { e => raise DecodeError(codec_err_msg(e)) }
      Datum::Double(v.to_double())
    }
    (Schema::Float, Schema::Float) => {
      let v = dec.read_float() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Float(v)
    }
    (Schema::Float, Schema::Double) => {
      let v = dec.read_float() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Double(v.to_double())
    }
    (Schema::Double, Schema::Double) => {
      let v = dec.read_double() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Double(v)
    }
    (Schema::Bytes, Schema::Bytes) => {
      let v = dec.read_bytes() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Bytes(v)
    }
    (Schema::String, Schema::String) => {
      let v = dec.read_string() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::String(v)
    }
    (Schema::String, Schema::Bytes) => {
      let v = dec.read_string() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Bytes(string_to_utf8_bytes(v))
    }
    (Schema::Bytes, Schema::String) => {
      let v = dec.read_bytes() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::String(utf8_bytes_to_string(v))
    }
    (Schema::Fixed(wf), Schema::Fixed(rf)) => {
      if wf.size != rf.size ||
        !named_matches(wf.name, wf.fullname, rf.name, rf.ns, rf.aliases) {
        raise ResolutionError(
          "incompatible fixed schemas: writer \{wf.fullname}(\{wf.size}) vs reader \{rf.fullname}(\{rf.size})",
        )
      }
      let v = dec.read_fixed(wf.size) catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      Datum::Fixed(v)
    }
    (Schema::Enum(we), Schema::Enum(re)) => {
      if !named_matches(we.name, we.fullname, re.name, re.ns, re.aliases) {
        raise ResolutionError(
          "incompatible enum schemas: writer \{we.fullname} vs reader \{re.fullname}",
        )
      }
      let idx = dec.read_int() catch {
        e => raise DecodeError(codec_err_msg(e))
      }
      if idx < 0 || idx >= we.symbols.length() {
        raise DecodeError("writer enum index \{idx} out of range")
      }
      let w_sym = we.symbols[idx]
      if re.symbols.contains(w_sym) {
        Datum::Enum(w_sym)
      } else {
        match re.default_symbol {
          Some(def_sym) => Datum::Enum(def_sym)
          None =>
            raise ResolutionError(
              "enum symbol '\{w_sym}' not in reader enum \{re.fullname} and no default",
            )
        }
      }
    }
    (Schema::Array(wi), Schema::Array(ri)) => {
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
        for _ in 0..<block_count.to_int() {
          items.push(
            decode_resolved_from(
              dec,
              wi,
              ri,
              writer_registry~,
              reader_registry~,
            ),
          )
        }
        match expected_end {
          Some(end_pos) =>
            if dec.position() != end_pos {
              raise DecodeError("array block byte size mismatch")
            }
          None => ()
        }
      }
      Datum::Array(items)
    }
    (Schema::Map(wv), Schema::Map(rv)) => {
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
        for _ in 0..<block_count.to_int() {
          let k = dec.read_string() catch {
            e => raise DecodeError(codec_err_msg(e))
          }
          let v = decode_resolved_from(
            dec,
            wv,
            rv,
            writer_registry~,
            reader_registry~,
          )
          entries[k] = v
        }
        match expected_end {
          Some(end_pos) =>
            if dec.position() != end_pos {
              raise DecodeError("map block byte size mismatch")
            }
          None => ()
        }
      }
      Datum::Map(entries)
    }
    (Schema::Record(wr), Schema::Record(rr)) => {
      if !named_matches(wr.name, wr.fullname, rr.name, rr.ns, rr.aliases) {
        raise ResolutionError(
          "incompatible record schemas: writer \{wr.fullname} vs reader \{rr.fullname}",
        )
      }
      let fields = decode_resolved_fields_from(
        dec,
        wr.fields,
        rr.fields,
        writer_registry~,
        reader_registry~,
      )
      Datum::Record(fields)
    }
    _ => raise ResolutionError("incompatible writer and reader schemas")
  }
}

///|
/// Decodes a complete binary datum with schema resolution from `writer` to `reader`,
/// raising a decoding error if trailing bytes remain.
pub fn decode_resolved(
  writer : Schema,
  reader : Schema,
  data : Bytes,
  writer_registry~ : Map[String, Schema] = Map([]),
  reader_registry~ : Map[String, Schema] = Map([]),
) -> Datum raise SchemaError {
  let dec = @codec.Decoder::new(data)
  let val = decode_resolved_from(
    dec,
    writer,
    reader,
    writer_registry~,
    reader_registry~,
  )
  dec.ensure_eof() catch {
    e => raise DecodeError(codec_err_msg(e))
  }
  val
}
