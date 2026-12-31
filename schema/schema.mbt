///|
/// Errors produced while parsing Avro schemas or encoding, decoding, and resolving data.
#derive(Eq, Debug)
pub(all) suberror SchemaError {
  InvalidJson(String)
  InvalidSchema(String)
  UnknownType(String)
  DuplicateName(String)
  InvalidName(String)
  InvalidDefault(String)
  EncodeError(String)
  DecodeError(String)
  ResolutionError(String)
}

///|
/// Definition of a record field, including its schema, documentation, default value, sort order, and aliases.
#derive(Eq, Debug)
pub(all) struct FieldSchema {
  name : String
  schema : Schema
  doc : String?
  default_value : Json?
  order : String?
  aliases : Array[String]
}

///|
/// Definition of a named Avro record with ordered fields; `is_error` marks an error record.
#derive(Eq, Debug)
pub(all) struct RecordSchema {
  name : String
  ns : String?
  fullname : String
  doc : String?
  aliases : Array[String]
  fields : Array[FieldSchema]
  is_error : Bool
}

///|
/// Definition of a named Avro enum, its ordered symbols, and an optional default symbol.
#derive(Eq, Debug)
pub(all) struct EnumSchema {
  name : String
  ns : String?
  fullname : String
  doc : String?
  aliases : Array[String]
  symbols : Array[String]
  default_symbol : String?
}

///|
/// Definition of a named Avro fixed type whose values contain exactly `size` bytes.
#derive(Eq, Debug)
pub(all) struct FixedSchema {
  name : String
  ns : String?
  fullname : String
  doc : String?
  aliases : Array[String]
  size : Int32
}

///|
/// An Avro schema representing a primitive, complex, named, or logical type.
/// `NamedRef` refers to a named type by its full name and is resolved through a type registry.
#derive(Eq, Debug)
pub(all) enum Schema {
  Null
  Boolean
  Int
  Long
  Float
  Double
  Bytes
  String
  Record(RecordSchema)
  Enum(EnumSchema)
  Array(Schema)
  Map(Schema)
  Union(Array[Schema])
  Fixed(FixedSchema)
  NamedRef(String)
  Logical(LogicalType, Schema)
}

///|
/// Apache Avro 1.12.0 standard logical types.
#derive(Eq, Debug)
pub(all) enum LogicalType {
  Date
  TimeMillis
  TimeMicros
  TimestampMillis
  TimestampMicros
  LocalTimestampMillis
  LocalTimestampMicros
  Uuid
  Decimal(Int32, Int32)
  Duration
}

///|
/// Strips any LogicalType wrapper to obtain the underlying wire Schema.
pub fn unwrap_logical(s : Schema) -> Schema {
  match s {
    Logical(_, inner) => unwrap_logical(inner)
    other => other
  }
}

///|
fn max_decimal_precision_for_fixed(size : Int32) -> Int32 {
  // floor(log10(2^(8*size - 1) - 1)) ~= floor((8*size - 1) * 0.3010299956639812)
  let bits = 8 * size - 1
  (bits.to_double() * 0.3010299956639812).to_int()
}

///|
fn apply_logical_type(obj : Map[String, Json], base : Schema) -> Schema {
  let lt_name = match obj.get("logicalType") {
    Some(Json::String(s)) => s
    _ => return base
  }
  match (lt_name, base) {
    ("date", Int) => Logical(Date, base)
    ("time-millis", Int) => Logical(TimeMillis, base)
    ("time-micros", Long) => Logical(TimeMicros, base)
    ("timestamp-millis", Long) => Logical(TimestampMillis, base)
    ("timestamp-micros", Long) => Logical(TimestampMicros, base)
    ("local-timestamp-millis", Long) => Logical(LocalTimestampMillis, base)
    ("local-timestamp-micros", Long) => Logical(LocalTimestampMicros, base)
    ("uuid", String) => Logical(Uuid, base)
    ("duration", Fixed(f)) =>
      if f.size == 12 {
        Logical(Duration, base)
      } else {
        base
      }
    ("decimal", Bytes) | ("decimal", Fixed(_)) => {
      let precision = match obj.get("precision") {
        Some(Json::Number(n, ..)) => {
          let i = n.to_int()
          if i <= 0 || i.to_double() != n {
            return base
          }
          i
        }
        _ => return base
      }
      let scale = match obj.get("scale") {
        Some(Json::Number(n, ..)) => {
          let i = n.to_int()
          if i < 0 || i.to_double() != n {
            return base
          }
          i
        }
        None => 0
        _ => return base
      }
      if scale > precision {
        return base
      }
      match base {
        Fixed(f) =>
          if precision > max_decimal_precision_for_fixed(f.size) {
            return base
          }
        _ => ()
      }
      Logical(Decimal(precision, scale), base)
    }
    // Avro 1.12.0 spec: unknown or invalid logical types MUST be ignored.
    _ => base
  }
}

///|
/// Returns whether `s` is a valid unqualified Avro name: an ASCII letter or underscore,
/// followed by ASCII letters, digits, or underscores.
pub fn is_valid_avro_name(s : String) -> Bool {
  if s.length() == 0 {
    return false
  }
  for i in 0..<s.length() {
    let c = s[i].to_int()
    let is_alpha = (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c == 95
    let is_digit = c >= 48 && c <= 57
    if i == 0 {
      if !is_alpha {
        return false
      }
    } else if !is_alpha && !is_digit {
      return false
    }
  }
  true
}

///|
/// Validates a dot-separated Avro namespace (each segment must be a valid Avro name).
pub fn is_valid_avro_namespace(ns : String) -> Bool {
  if ns.length() == 0 {
    return true
  }
  let mut start = 0
  for i in 0..<ns.length() {
    if ns[i] == '.' {
      let seg = ns[start:i].to_owned()
      if !is_valid_avro_name(seg) {
        return false
      }
      start = i + 1
    }
  }
  let last = ns[start:].to_owned()
  is_valid_avro_name(last)
}

///|
/// Splits a raw Avro name into (short_name, namespace, fullname) and validates all segments.
pub fn split_fullname(
  raw_name : String,
  explicit_ns : String?,
  enclosing_ns : String?,
) -> (String, String?, String) raise SchemaError {
  if raw_name.length() == 0 {
    raise InvalidName("empty name")
  }
  let mut last_dot = -1
  for i in 0..<raw_name.length() {
    if raw_name[i] == '.' {
      last_dot = i
    }
  }
  if last_dot >= 0 {
    let ns_part = raw_name[0:last_dot].to_owned()
    let short_name = raw_name[last_dot + 1:].to_owned()
    if !is_valid_avro_name(short_name) {
      raise InvalidName("invalid short name: \{short_name}")
    }
    if ns_part.length() > 0 && !is_valid_avro_namespace(ns_part) {
      raise InvalidName("invalid namespace: \{ns_part}")
    }
    let ns_opt : String? = if ns_part.length() == 0 {
      None
    } else {
      Some(ns_part)
    }
    let full = match ns_opt {
      Some(ns) => "\{ns}.\{short_name}"
      None => short_name
    }
    (short_name, ns_opt, full)
  } else {
    if !is_valid_avro_name(raw_name) {
      raise InvalidName("invalid name: \{raw_name}")
    }
    let resolved_ns : String? = match explicit_ns {
      Some(ns) =>
        if ns.length() == 0 {
          None
        } else {
          if !is_valid_avro_namespace(ns) {
            raise InvalidName("invalid namespace: \{ns}")
          }
          Some(ns)
        }
      None => enclosing_ns
    }
    let full = match resolved_ns {
      Some(ns) => "\{ns}.\{raw_name}"
      None => raw_name
    }
    (raw_name, resolved_ns, full)
  }
}

///|
/// Returns the part of a name after its last dot, or the original name if it contains no dot.
pub fn unqualified_name(name : String) -> String {
  let mut last_dot = -1
  for i in 0..<name.length() {
    if name[i] == '.' {
      last_dot = i
    }
  }
  if last_dot >= 0 {
    name[last_dot + 1:].to_owned()
  } else {
    name
  }
}

///|
fn parse_string_field(
  obj : Map[String, Json],
  key : String,
) -> String? raise SchemaError {
  match obj.get(key) {
    None => None
    Some(Json::Null) => None
    Some(Json::String(s)) => Some(s)
    Some(_) => raise InvalidSchema("field '\{key}' must be a string")
  }
}

///|
fn parse_string_array_field(
  obj : Map[String, Json],
  key : String,
) -> Array[String] raise SchemaError {
  match obj.get(key) {
    None => []
    Some(Json::Array(arr)) => {
      let out : Array[String] = []
      for item in arr {
        match item {
          Json::String(s) => out.push(s)
          _ => raise InvalidSchema("field '\{key}' elements must be strings")
        }
      }
      out
    }
    Some(_) => raise InvalidSchema("field '\{key}' must be an array of strings")
  }
}

///|
fn resolve_type_name(
  name : String,
  enclosing_ns : String?,
  registry : Map[String, Schema],
  in_progress : Map[String, Bool],
) -> Schema raise SchemaError {
  match name {
    "null" => Null
    "boolean" => Boolean
    "int" => Int
    "long" => Long
    "float" => Float
    "double" => Double
    "bytes" => Bytes
    "string" => String
    _ => {
      let has_dot = name.contains(".")
      let full = if has_dot {
        name
      } else {
        match enclosing_ns {
          Some(ns) => "\{ns}.\{name}"
          None => name
        }
      }
      if in_progress.contains(full) {
        return NamedRef(full)
      }
      match registry.get(full) {
        Some(s) => s
        None =>
          match registry.get(name) {
            Some(s) => s
            None => raise UnknownType(name)
          }
      }
    }
  }
}

///|
/// Parses an Avro schema from a JSON value, using `enclosing_ns` for unqualified names.
/// Named types defined during parsing are added to the supplied `registry`.
pub fn parse_schema_json(
  j : Json,
  enclosing_ns~ : String? = None,
  registry~ : Map[String, Schema] = Map([]),
) -> Schema raise SchemaError {
  let in_progress : Map[String, Bool] = Map([])
  parse_schema_inner(j, enclosing_ns, registry, in_progress)
}

///|
fn parse_schema_inner(
  j : Json,
  enclosing_ns : String?,
  registry : Map[String, Schema],
  in_progress : Map[String, Bool],
) -> Schema raise SchemaError {
  match j {
    Json::String(name) =>
      resolve_type_name(name, enclosing_ns, registry, in_progress)
    Json::Array(branches) => {
      if branches.length() == 0 {
        raise InvalidSchema("union must not be empty")
      }
      let schemas : Array[Schema] = []
      let seen_kinds : Map[String, Bool] = Map([])
      for b in branches {
        let s = parse_schema_inner(b, enclosing_ns, registry, in_progress)
        match s {
          Union(_) => raise InvalidSchema("nested unions are not allowed")
          _ => ()
        }
        let key = union_branch_key(s)
        if seen_kinds.contains(key) {
          raise InvalidSchema("duplicate union branch: \{key}")
        }
        seen_kinds[key] = true
        schemas.push(s)
      }
      Union(schemas)
    }
    Json::Object(obj) => {
      let type_val = match obj.get("type") {
        Some(Json::String(t)) => t
        _ => raise InvalidSchema("schema object missing string 'type'")
      }
      match type_val {
        "null" => apply_logical_type(obj, Null)
        "boolean" => apply_logical_type(obj, Boolean)
        "int" => apply_logical_type(obj, Int)
        "long" => apply_logical_type(obj, Long)
        "float" => apply_logical_type(obj, Float)
        "double" => apply_logical_type(obj, Double)
        "bytes" => apply_logical_type(obj, Bytes)
        "string" => apply_logical_type(obj, String)
        "array" => {
          let items_json = match obj.get("items") {
            Some(v) => v
            None => raise InvalidSchema("array schema missing 'items'")
          }
          Array(
            parse_schema_inner(items_json, enclosing_ns, registry, in_progress),
          )
        }
        "map" => {
          let values_json = match obj.get("values") {
            Some(v) => v
            None => raise InvalidSchema("map schema missing 'values'")
          }
          Map(
            parse_schema_inner(values_json, enclosing_ns, registry, in_progress),
          )
        }
        "enum" => {
          let raw_name = match parse_string_field(obj, "name") {
            Some(n) => n
            None => raise InvalidSchema("enum schema missing 'name'")
          }
          let explicit_ns = parse_string_field(obj, "namespace")
          let (short_name, ns_opt, fullname) = split_fullname(
            raw_name, explicit_ns, enclosing_ns,
          )
          if registry.contains(fullname) {
            raise DuplicateName(fullname)
          }
          let symbols = parse_string_array_field(obj, "symbols")
          if symbols.length() == 0 {
            raise InvalidSchema(
              "enum '\{fullname}' must have at least one symbol",
            )
          }
          let seen_sym : Map[String, Bool] = Map([])
          for sym in symbols {
            if !is_valid_avro_name(sym) {
              raise InvalidName("invalid enum symbol: \{sym}")
            }
            if seen_sym.contains(sym) {
              raise InvalidSchema("duplicate enum symbol: \{sym}")
            }
            seen_sym[sym] = true
          }
          let default_symbol = parse_string_field(obj, "default")
          match default_symbol {
            Some(ds) =>
              if !seen_sym.contains(ds) {
                raise InvalidDefault(
                  "enum default '\{ds}' is not in symbols of \{fullname}",
                )
              }
            None => ()
          }
          let aliases = parse_string_array_field(obj, "aliases")
          let doc = parse_string_field(obj, "doc")
          let schema = Schema::Enum({
            name: short_name,
            ns: ns_opt,
            fullname,
            doc,
            aliases,
            symbols,
            default_symbol,
          })
          registry[fullname] = schema
          schema
        }
        "fixed" => {
          let raw_name = match parse_string_field(obj, "name") {
            Some(n) => n
            None => raise InvalidSchema("fixed schema missing 'name'")
          }
          let explicit_ns = parse_string_field(obj, "namespace")
          let (short_name, ns_opt, fullname) = split_fullname(
            raw_name, explicit_ns, enclosing_ns,
          )
          if registry.contains(fullname) {
            raise DuplicateName(fullname)
          }
          let size = match obj.get("size") {
            Some(Json::Number(n, ..)) => {
              let i = n.to_int()
              if i <= 0 || i.to_double() != n {
                raise InvalidSchema("fixed size must be a positive integer")
              }
              i
            }
            _ => raise InvalidSchema("fixed schema missing integer 'size'")
          }
          let aliases = parse_string_array_field(obj, "aliases")
          let doc = parse_string_field(obj, "doc")
          let schema = Schema::Fixed({
            name: short_name,
            ns: ns_opt,
            fullname,
            doc,
            aliases,
            size,
          })
          let final_schema = apply_logical_type(obj, schema)
          registry[fullname] = final_schema
          final_schema
        }
        "record" | "error" => {
          let is_error = type_val == "error"
          let raw_name = match parse_string_field(obj, "name") {
            Some(n) => n
            None => raise InvalidSchema("record schema missing 'name'")
          }
          let explicit_ns = parse_string_field(obj, "namespace")
          let (short_name, ns_opt, fullname) = split_fullname(
            raw_name, explicit_ns, enclosing_ns,
          )
          if registry.contains(fullname) || in_progress.contains(fullname) {
            raise DuplicateName(fullname)
          }
          in_progress[fullname] = true
          let fields_json = match obj.get("fields") {
            Some(Json::Array(arr)) => arr
            _ =>
              raise InvalidSchema("record '\{fullname}' missing array 'fields'")
          }
          let fields = parse_record_fields(
            fields_json, ns_opt, registry, in_progress,
          )
          let aliases = parse_string_array_field(obj, "aliases")
          let doc = parse_string_field(obj, "doc")
          let schema = Schema::Record({
            name: short_name,
            ns: ns_opt,
            fullname,
            doc,
            aliases,
            fields,
            is_error,
          })
          in_progress.remove(fullname)
          registry[fullname] = schema
          schema
        }
        other => resolve_type_name(other, enclosing_ns, registry, in_progress)
      }
    }
    _ => raise InvalidSchema("schema must be a JSON string, array, or object")
  }
}

///|
/// Parses the JSON array of fields for a record, rejecting invalid or duplicate field names.
/// `in_progress` tracks named types currently being defined so recursive references can be resolved.
pub fn parse_record_fields(
  fields_json : Array[Json],
  enclosing_ns : String?,
  registry : Map[String, Schema],
  in_progress : Map[String, Bool],
) -> Array[FieldSchema] raise SchemaError {
  let fields : Array[FieldSchema] = []
  let seen : Map[String, Bool] = Map([])
  for fj in fields_json {
    let fobj = match fj {
      Json::Object(o) => o
      _ => raise InvalidSchema("record field must be a JSON object")
    }
    let fname = match parse_string_field(fobj, "name") {
      Some(n) => n
      None => raise InvalidSchema("record field missing 'name'")
    }
    if !is_valid_avro_name(fname) {
      raise InvalidName("invalid field name: \{fname}")
    }
    if seen.contains(fname) {
      raise DuplicateName("duplicate field: \{fname}")
    }
    seen[fname] = true
    let ftype_json = match fobj.get("type") {
      Some(v) => v
      None => raise InvalidSchema("record field '\{fname}' missing 'type'")
    }
    let fschema = parse_schema_inner(
      ftype_json, enclosing_ns, registry, in_progress,
    )
    let fdoc = parse_string_field(fobj, "doc")
    let forder = parse_string_field(fobj, "order")
    let faliases = parse_string_array_field(fobj, "aliases")
    let fdefault = fobj.get("default")
    fields.push({
      name: fname,
      schema: fschema,
      doc: fdoc,
      default_value: fdefault,
      order: forder,
      aliases: faliases,
    })
  }
  fields
}

///|
fn union_branch_key(s : Schema) -> String {
  match s {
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
    Record(r) => "named:\{r.fullname}"
    Enum(e) => "named:\{e.fullname}"
    Fixed(f) => "named:\{f.fullname}"
    NamedRef(n) => "named:\{n}"
    Union(_) => "union"
    Logical(_, inner) => union_branch_key(inner)
  }
}

///|
/// Parses an Avro schema from JSON text.
pub fn parse_schema(text : String) -> Schema raise SchemaError {
  let j = @json.parse(text) catch { _ => raise InvalidJson("invalid JSON") }
  parse_schema_json(j)
}

///|
/// Parses an Avro schema from JSON text and also returns the registry of named types
/// indexed by full name, which can be used to resolve named references.
pub fn parse_schema_with_registry(
  text : String,
) -> (Schema, Map[String, Schema]) raise SchemaError {
  let j = @json.parse(text) catch { err => raise InvalidJson(err.to_string()) }
  let registry : Map[String, Schema] = Map([])
  let s = parse_schema_json(j, registry~)
  (s, registry)
}

///|
/// Resolves a `NamedRef` through `registry` and returns any other schema unchanged.
/// Raises `UnknownType` if the referenced name is not registered.
pub fn resolve_ref(
  s : Schema,
  registry : Map[String, Schema],
) -> Schema raise SchemaError {
  match s {
    NamedRef(name) =>
      match registry.get(name) {
        Some(target) => target
        None => raise UnknownType(name)
      }
    other => other
  }
}

///|
fn format_name_for_ns(
  short_name : String,
  type_ns : String?,
  fullname : String,
  enclosing_ns : String?,
) -> String {
  if type_ns == enclosing_ns {
    short_name
  } else {
    fullname
  }
}

///|
/// Converts a schema to JSON, emitting references for previously written named types.
/// `known_names` is updated as named types are emitted, and `enclosing_ns` determines
/// how qualified and unqualified names are written.
pub fn schema_to_json(
  s : Schema,
  known_names : Map[String, Bool],
  enclosing_ns : String?,
) -> Json {
  match s {
    Logical(lt, inner) => {
      let base_json = schema_to_json(inner, known_names, enclosing_ns)
      let obj : Map[String, Json] = match base_json {
        Json::Object(o) => o
        Json::String(t) => {
          let m : Map[String, Json] = Map([])
          m["type"] = Json::string(t)
          m
        }
        other => return other
      }
      match lt {
        Date => obj["logicalType"] = Json::string("date")
        TimeMillis => obj["logicalType"] = Json::string("time-millis")
        TimeMicros => obj["logicalType"] = Json::string("time-micros")
        TimestampMillis => obj["logicalType"] = Json::string("timestamp-millis")
        TimestampMicros => obj["logicalType"] = Json::string("timestamp-micros")
        LocalTimestampMillis =>
          obj["logicalType"] = Json::string("local-timestamp-millis")
        LocalTimestampMicros =>
          obj["logicalType"] = Json::string("local-timestamp-micros")
        Uuid => obj["logicalType"] = Json::string("uuid")
        Duration => obj["logicalType"] = Json::string("duration")
        Decimal(p, sc) => {
          obj["logicalType"] = Json::string("decimal")
          obj["precision"] = Json::number(p.to_double())
          if sc != 0 {
            obj["scale"] = Json::number(sc.to_double())
          }
        }
      }
      Json::object(obj)
    }
    Null => Json::string("null")
    Boolean => Json::string("boolean")
    Int => Json::string("int")
    Long => Json::string("long")
    Float => Json::string("float")
    Double => Json::string("double")
    Bytes => Json::string("bytes")
    String => Json::string("string")
    NamedRef(full) => {
      let short = unqualified_name(full)
      let ns_opt : String? = if short.length() < full.length() {
        Some(full[0:full.length() - short.length() - 1].to_owned())
      } else {
        None
      }
      Json::string(format_name_for_ns(short, ns_opt, full, enclosing_ns))
    }
    Array(items) => {
      let obj : Map[String, Json] = Map([])
      obj["type"] = Json::string("array")
      obj["items"] = schema_to_json(items, known_names, enclosing_ns)
      Json::object(obj)
    }
    Map(values) => {
      let obj : Map[String, Json] = Map([])
      obj["type"] = Json::string("map")
      obj["values"] = schema_to_json(values, known_names, enclosing_ns)
      Json::object(obj)
    }
    Union(branches) => {
      let arr : Array[Json] = []
      for b in branches {
        arr.push(schema_to_json(b, known_names, enclosing_ns))
      }
      Json::array(arr)
    }
    Enum(e) => {
      if known_names.contains(e.fullname) {
        return Json::string(
          format_name_for_ns(e.name, e.ns, e.fullname, enclosing_ns),
        )
      }
      known_names[e.fullname] = true
      let obj : Map[String, Json] = Map([])
      obj["type"] = Json::string("enum")
      obj["name"] = Json::string(e.name)
      match e.ns {
        Some(ns) =>
          if e.ns != enclosing_ns {
            obj["namespace"] = Json::string(ns)
          }
        None =>
          if enclosing_ns is Some(_) {
            obj["namespace"] = Json::string("")
          }
      }
      match e.doc {
        Some(d) => obj["doc"] = Json::string(d)
        None => ()
      }
      let syms : Array[Json] = []
      for sym in e.symbols {
        syms.push(Json::string(sym))
      }
      obj["symbols"] = Json::array(syms)
      match e.default_symbol {
        Some(ds) => obj["default"] = Json::string(ds)
        None => ()
      }
      if e.aliases.length() > 0 {
        let als : Array[Json] = []
        for a in e.aliases {
          als.push(Json::string(a))
        }
        obj["aliases"] = Json::array(als)
      }
      Json::object(obj)
    }
    Fixed(f) => {
      if known_names.contains(f.fullname) {
        return Json::string(
          format_name_for_ns(f.name, f.ns, f.fullname, enclosing_ns),
        )
      }
      known_names[f.fullname] = true
      let obj : Map[String, Json] = Map([])
      obj["type"] = Json::string("fixed")
      obj["name"] = Json::string(f.name)
      match f.ns {
        Some(ns) =>
          if f.ns != enclosing_ns {
            obj["namespace"] = Json::string(ns)
          }
        None =>
          if enclosing_ns is Some(_) {
            obj["namespace"] = Json::string("")
          }
      }
      match f.doc {
        Some(d) => obj["doc"] = Json::string(d)
        None => ()
      }
      obj["size"] = Json::number(f.size.to_double())
      if f.aliases.length() > 0 {
        let als : Array[Json] = []
        for a in f.aliases {
          als.push(Json::string(a))
        }
        obj["aliases"] = Json::array(als)
      }
      Json::object(obj)
    }
    Record(r) => {
      if known_names.contains(r.fullname) {
        return Json::string(
          format_name_for_ns(r.name, r.ns, r.fullname, enclosing_ns),
        )
      }
      known_names[r.fullname] = true
      let obj : Map[String, Json] = Map([])
      obj["type"] = Json::string(if r.is_error { "error" } else { "record" })
      obj["name"] = Json::string(r.name)
      match r.ns {
        Some(ns) =>
          if r.ns != enclosing_ns {
            obj["namespace"] = Json::string(ns)
          }
        None =>
          if enclosing_ns is Some(_) {
            obj["namespace"] = Json::string("")
          }
      }
      match r.doc {
        Some(d) => obj["doc"] = Json::string(d)
        None => ()
      }
      let f_arr : Array[Json] = []
      for f in r.fields {
        f_arr.push(field_to_json(f, known_names, r.ns))
      }
      obj["fields"] = Json::array(f_arr)
      if r.aliases.length() > 0 {
        let als : Array[Json] = []
        for a in r.aliases {
          als.push(Json::string(a))
        }
        obj["aliases"] = Json::array(als)
      }
      Json::object(obj)
    }
  }
}

///|
/// Converts a record field and its optional attributes to JSON, tracking previously written
/// named types in `known_names`.
pub fn field_to_json(
  f : FieldSchema,
  known_names : Map[String, Bool],
  enclosing_ns : String?,
) -> Json {
  let obj : Map[String, Json] = Map([])
  obj["name"] = Json::string(f.name)
  obj["type"] = schema_to_json(f.schema, known_names, enclosing_ns)
  match f.doc {
    Some(d) => obj["doc"] = Json::string(d)
    None => ()
  }
  match f.default_value {
    Some(dv) => obj["default"] = dv
    None => ()
  }
  match f.order {
    Some(o) => obj["order"] = Json::string(o)
    None => ()
  }
  if f.aliases.length() > 0 {
    let als : Array[Json] = []
    for a in f.aliases {
      als.push(Json::string(a))
    }
    obj["aliases"] = Json::array(als)
  }
  Json::object(obj)
}
