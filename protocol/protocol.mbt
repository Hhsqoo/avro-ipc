///|
/// Errors produced while parsing or validating an Avro .avpr protocol declaration.
#derive(Eq, Debug)
pub(all) suberror ProtocolError {
  InvalidJson(String)
  InvalidProtocol(String)
  SchemaFailure(@schema.SchemaError)
}

///|
/// An RPC message declaration containing request fields, response and error schemas,
/// and whether the message is one-way. `effective_errors` adds the system-error string
/// to the declared application errors.
#derive(Eq, Debug)
pub(all) struct Message {
  name : String
  doc : String?
  request : Array[@schema.FieldSchema]
  response : @schema.Schema
  declared_errors : Array[@schema.Schema]
  effective_errors : @schema.Schema
  one_way : Bool
}

///|
/// Parsed Apache Avro .avpr protocol with canonical JSON representation and 16-byte MD5 hash.
#derive(Eq, Debug)
pub(all) struct Protocol {
  name : String
  ns : String?
  fullname : String
  doc : String?
  types : Array[@schema.Schema]
  type_registry : Map[String, @schema.Schema]
  messages : Map[String, Message]
  message_order : Array[String]
  json_text : String
  md5 : Bytes
}

///|
/// Returns the protocol's MD5 digest as a lowercase hexadecimal string.
pub fn Protocol::md5_hex(self : Protocol) -> String {
  @codec.bytes_to_hex(self.md5)
}

///|
/// Looks up a message by name, returning `None` if the protocol does not declare it.
pub fn Protocol::get_message(self : Protocol, name : String) -> Message? {
  self.messages.get(name)
}

///|
/// Returns the stored canonical JSON representation of this protocol.
pub fn Protocol::to_json_string(self : Protocol) -> String {
  self.json_text
}

///|
fn parse_opt_string(
  obj : Map[String, Json],
  key : String,
) -> String? raise ProtocolError {
  match obj.get(key) {
    None | Some(Json::Null) => None
    Some(Json::String(s)) => Some(s)
    Some(_) =>
      raise InvalidProtocol("protocol attribute '\{key}' must be a string")
  }
}

///|
fn build_effective_errors(declared : Array[@schema.Schema]) -> @schema.Schema {
  let branches : Array[@schema.Schema] = [@schema.Schema::String]
  for s in declared {
    if s != @schema.Schema::String {
      branches.push(s)
    }
  }
  @schema.Schema::Union(branches)
}

///|
fn render_protocol_json(
  name : String,
  ns : String?,
  doc : String?,
  types : Array[@schema.Schema],
  message_order : Array[String],
  messages : Map[String, Message],
) -> String {
  let root : Map[String, Json] = Map([])
  root["protocol"] = Json::string(name)
  match ns {
    Some(n) => root["namespace"] = Json::string(n)
    None => ()
  }
  match doc {
    Some(d) => root["doc"] = Json::string(d)
    None => ()
  }
  let known : Map[String, Bool] = Map([])
  let types_arr : Array[Json] = []
  for t in types {
    types_arr.push(@schema.schema_to_json(t, known, ns))
  }
  root["types"] = Json::array(types_arr)
  let msgs_obj : Map[String, Json] = Map([])
  for mname in message_order {
    match messages.get(mname) {
      Some(msg) => {
        let mobj : Map[String, Json] = Map([])
        match msg.doc {
          Some(d) => mobj["doc"] = Json::string(d)
          None => ()
        }
        let req_arr : Array[Json] = []
        for f in msg.request {
          req_arr.push(@schema.field_to_json(f, known, ns))
        }
        mobj["request"] = Json::array(req_arr)
        mobj["response"] = @schema.schema_to_json(msg.response, known, ns)
        if msg.one_way {
          mobj["one-way"] = Json::boolean(true)
        } else if msg.declared_errors.length() > 0 {
          let errs_arr : Array[Json] = []
          for es in msg.declared_errors {
            errs_arr.push(@schema.schema_to_json(es, known, ns))
          }
          mobj["errors"] = Json::array(errs_arr)
        }
        msgs_obj[mname] = Json::object(mobj)
      }
      None => ()
    }
  }
  root["messages"] = Json::object(msgs_obj)
  Json::object(root).stringify()
}

///|
/// Parses and validates an Apache Avro 1.12.0 .avpr JSON protocol declaration.
pub fn parse_protocol(text : String) -> Protocol raise ProtocolError {
  let parsed = @json.parse(text) catch {
    _ => raise InvalidJson("invalid JSON in protocol declaration")
  }
  let obj = match parsed {
    Json::Object(o) => o
    _ => raise InvalidProtocol("protocol must be a JSON object")
  }
  let raw_name = match parse_opt_string(obj, "protocol") {
    Some(n) => n
    None => raise InvalidProtocol("missing required 'protocol' name")
  }
  let explicit_ns = parse_opt_string(obj, "namespace")
  let (name, ns, fullname) = @schema.split_fullname(raw_name, explicit_ns, None) catch {
    e => raise SchemaFailure(e)
  }
  let doc = parse_opt_string(obj, "doc")
  let type_registry : Map[String, @schema.Schema] = Map([])
  let types : Array[@schema.Schema] = []
  match obj.get("types") {
    None | Some(Json::Null) => ()
    Some(Json::Array(type_list)) =>
      for tj in type_list {
        let s = @schema.parse_schema_json(
          tj,
          enclosing_ns=ns,
          registry=type_registry,
        ) catch {
          e => raise SchemaFailure(e)
        }
        match s {
          @schema.Schema::Record(_)
          | @schema.Schema::Enum(_)
          | @schema.Schema::Fixed(_) => types.push(s)
          _ =>
            raise InvalidProtocol(
              "protocol 'types' entries must be named types (record, error, enum, or fixed)",
            )
        }
      }
    Some(_) => raise InvalidProtocol("'types' must be a JSON array")
  }
  let messages : Map[String, Message] = Map([])
  let message_order : Array[String] = []
  match obj.get("messages") {
    None | Some(Json::Null) => ()
    Some(Json::Object(mobj)) =>
      for mname, mval in mobj {
        let mdef = match mval {
          Json::Object(mo) => mo
          _ => raise InvalidProtocol("message '\{mname}' must be a JSON object")
        }
        let mdoc = parse_opt_string(mdef, "doc")
        let req_json = match mdef.get("request") {
          Some(Json::Array(arr)) => arr
          _ =>
            raise InvalidProtocol(
              "message '\{mname}' missing required 'request' array",
            )
        }
        let in_progress : Map[String, Bool] = Map([])
        let req_fields = @schema.parse_record_fields(
          req_json, ns, type_registry, in_progress,
        ) catch {
          e => raise SchemaFailure(e)
        }
        let one_way = match mdef.get("one-way") {
          None | Some(Json::Null) => false
          Some(Json::True) => true
          Some(Json::False) => false
          Some(_) =>
            raise InvalidProtocol(
              "message '\{mname}' attribute 'one-way' must be a boolean",
            )
        }
        let response = match mdef.get("response") {
          Some(rj) =>
            @schema.parse_schema_json(
              rj,
              enclosing_ns=ns,
              registry=type_registry,
            ) catch {
              e => raise SchemaFailure(e)
            }
          None =>
            if one_way {
              @schema.Schema::Null
            } else {
              raise InvalidProtocol(
                "message '\{mname}' missing required 'response' schema",
              )
            }
        }
        let declared_errors : Array[@schema.Schema] = []
        match mdef.get("errors") {
          None | Some(Json::Null) => ()
          Some(Json::Array(earr)) =>
            for ej in earr {
              let es = @schema.parse_schema_json(
                ej,
                enclosing_ns=ns,
                registry=type_registry,
              ) catch {
                e => raise SchemaFailure(e)
              }
              declared_errors.push(es)
            }
          Some(_) =>
            raise InvalidProtocol(
              "message '\{mname}' attribute 'errors' must be a JSON array",
            )
        }
        if one_way {
          if response != @schema.Schema::Null {
            raise InvalidProtocol(
              "one-way message '\{mname}' must have 'null' response",
            )
          }
          if declared_errors.length() > 0 {
            raise InvalidProtocol(
              "one-way message '\{mname}' cannot declare errors",
            )
          }
        }
        let effective_errors = build_effective_errors(declared_errors)
        messages[mname] = {
          name: mname,
          doc: mdoc,
          request: req_fields,
          response,
          declared_errors,
          effective_errors,
          one_way,
        }
        message_order.push(mname)
      }
    Some(_) => raise InvalidProtocol("'messages' must be a JSON object")
  }
  let json_text = render_protocol_json(
    name, ns, doc, types, message_order, messages,
  )
  let md5 = @codec.md5_string(json_text)
  {
    name,
    ns,
    fullname,
    doc,
    types,
    type_registry,
    messages,
    message_order,
    json_text,
    md5,
  }
}

///|
/// Hash-indexed cache mapping 16-byte MD5 protocol hashes to parsed Protocol values.
pub struct ProtocolCache {
  by_hash : Map[String, Protocol]
}

///|
/// Creates an empty protocol cache.
pub fn ProtocolCache::new() -> ProtocolCache {
  { by_hash: Map([]), }
}

///|
/// Caches a protocol under its own MD5 digest, replacing any existing entry for that digest.
pub fn ProtocolCache::put(self : ProtocolCache, proto : Protocol) -> Unit {
  self.by_hash[proto.md5_hex()] = proto
}

///|
/// Caches a protocol under an explicitly supplied hash, replacing any existing entry for that hash.
pub fn ProtocolCache::put_with_hash(
  self : ProtocolCache,
  hash : Bytes,
  proto : Protocol,
) -> Unit {
  self.by_hash[@codec.bytes_to_hex(hash)] = proto
}

///|
/// Returns the protocol cached under `hash`, or `None` if no entry exists.
pub fn ProtocolCache::get(self : ProtocolCache, hash : Bytes) -> Protocol? {
  self.by_hash.get(@codec.bytes_to_hex(hash))
}

///|
/// Returns whether the cache contains a protocol stored under `hash`.
pub fn ProtocolCache::contains(self : ProtocolCache, hash : Bytes) -> Bool {
  self.by_hash.contains(@codec.bytes_to_hex(hash))
}

///|
/// Returns the number of entries in the protocol cache.
pub fn ProtocolCache::size(self : ProtocolCache) -> Int32 {
  self.by_hash.length()
}
