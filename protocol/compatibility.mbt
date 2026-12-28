///|
/// Category of an Avro schema or protocol compatibility violation.
#derive(Eq, Debug)
pub(all) enum CompatibilityIssueKind {
  TypeMismatch
  MissingDefault
  NameMismatch
  FixedSizeMismatch
  MissingEnumSymbol
  UnionBranchIncompatible
  MissingMessage
  OneWayMismatch
}

///|
/// Structured report of a single Avro schema or protocol compatibility issue.
#derive(Eq, Debug)
pub(all) struct CompatibilityIssue {
  kind : CompatibilityIssueKind
  path : String
  message : String
}

///|
fn resolve_schema_wire(
  s : @schema.Schema,
  registry : Map[String, @schema.Schema],
) -> @schema.Schema {
  let u = @schema.unwrap_logical(s)
  match u {
    @schema.Schema::NamedRef(name) =>
      match registry.get(name) {
        Some(target) => @schema.unwrap_logical(target)
        None => u
      }
    other => other
  }
}

///|
fn expand_alias(alias_name : String, ns : String?) -> String {
  if alias_name.contains(".") {
    alias_name
  } else {
    match ns {
      Some(n) => if n.length() > 0 { "\{n}.\{alias_name}" } else { alias_name }
      None => alias_name
    }
  }
}

///|
fn named_type_matches(
  writer_name : String,
  writer_fullname : String,
  reader_name : String,
  reader_ns : String?,
  reader_aliases : Array[String],
) -> Bool {
  if writer_name == reader_name {
    return true
  }
  for a in reader_aliases {
    let full_alias = expand_alias(a, reader_ns)
    if full_alias == writer_fullname || a == writer_name {
      return true
    }
  }
  false
}

///|
fn check_fields_compat_inner(
  writer_fields : Array[@schema.FieldSchema],
  reader_fields : Array[@schema.FieldSchema],
  writer_registry : Map[String, @schema.Schema],
  reader_registry : Map[String, @schema.Schema],
  path : String,
  visited : Map[String, Bool],
  issues : Array[CompatibilityIssue],
) -> Unit {
  for rf in reader_fields {
    let mut matched : @schema.FieldSchema? = None
    for wf in writer_fields {
      if wf.name == rf.name {
        matched = Some(wf)
        break
      }
    }
    if matched is None {
      for a in rf.aliases {
        for wf in writer_fields {
          if wf.name == a {
            matched = Some(wf)
            break
          }
        }
        if matched is Some(_) {
          break
        }
      }
    }
    let fpath = if path.length() == 0 { rf.name } else { "\{path}.\{rf.name}" }
    match matched {
      Some(wf) =>
        check_schema_compat_inner(
          wf.schema,
          rf.schema,
          writer_registry,
          reader_registry,
          fpath,
          visited,
          issues,
        )
      None =>
        if rf.default_value is None {
          issues.push({
            kind: MissingDefault,
            path: fpath,
            message: "reader field '\{rf.name}' missing in writer and has no default value",
          })
        }
    }
  }
}

///|
fn check_schema_compat_inner(
  writer : @schema.Schema,
  reader : @schema.Schema,
  writer_registry : Map[String, @schema.Schema],
  reader_registry : Map[String, @schema.Schema],
  path : String,
  visited : Map[String, Bool],
  issues : Array[CompatibilityIssue],
) -> Unit {
  let w = resolve_schema_wire(writer, writer_registry)
  let r = resolve_schema_wire(reader, reader_registry)
  match (w, r) {
    (@schema.Schema::Union(w_branches), _) => {
      for i in 0..<w_branches.length() {
        let bpath = "\{path}[union:\{i}]"
        check_schema_compat_inner(
          w_branches[i],
          r,
          writer_registry,
          reader_registry,
          bpath,
          visited,
          issues,
        )
      }
      return
    }
    (_, @schema.Schema::Union(r_branches)) => {
      for rb in r_branches {
        let trial : Array[CompatibilityIssue] = []
        let trial_visited : Map[String, Bool] = Map([])
        for k, v in visited {
          trial_visited[k] = v
        }
        check_schema_compat_inner(
          w, rb, writer_registry, reader_registry, path, trial_visited, trial,
        )
        if trial.length() == 0 {
          return
        }
      }
      issues.push({
        kind: UnionBranchIncompatible,
        path,
        message: "writer schema does not match any branch in reader union",
      })
      return
    }
    _ => ()
  }
  match (w, r) {
    (@schema.Schema::Null, @schema.Schema::Null)
    | (@schema.Schema::Boolean, @schema.Schema::Boolean)
    | (@schema.Schema::Int, @schema.Schema::Int)
    | (@schema.Schema::Int, @schema.Schema::Long)
    | (@schema.Schema::Int, @schema.Schema::Float)
    | (@schema.Schema::Int, @schema.Schema::Double)
    | (@schema.Schema::Long, @schema.Schema::Long)
    | (@schema.Schema::Long, @schema.Schema::Float)
    | (@schema.Schema::Long, @schema.Schema::Double)
    | (@schema.Schema::Float, @schema.Schema::Float)
    | (@schema.Schema::Float, @schema.Schema::Double)
    | (@schema.Schema::Double, @schema.Schema::Double)
    | (@schema.Schema::Bytes, @schema.Schema::Bytes)
    | (@schema.Schema::String, @schema.Schema::String)
    | (@schema.Schema::String, @schema.Schema::Bytes)
    | (@schema.Schema::Bytes, @schema.Schema::String) => ()
    (@schema.Schema::Array(wi), @schema.Schema::Array(ri)) =>
      check_schema_compat_inner(
        wi,
        ri,
        writer_registry,
        reader_registry,
        "\{path}[]",
        visited,
        issues,
      )
    (@schema.Schema::Map(wv), @schema.Schema::Map(rv)) =>
      check_schema_compat_inner(
        wv,
        rv,
        writer_registry,
        reader_registry,
        "\{path}{}",
        visited,
        issues,
      )
    (@schema.Schema::Fixed(wf), @schema.Schema::Fixed(rf)) => {
      if !named_type_matches(wf.name, wf.fullname, rf.name, rf.ns, rf.aliases) {
        issues.push({
          kind: NameMismatch,
          path,
          message: "fixed name mismatch: writer '\{wf.fullname}' vs reader '\{rf.fullname}'",
        })
      }
      if wf.size != rf.size {
        issues.push({
          kind: FixedSizeMismatch,
          path,
          message: "fixed size mismatch: writer \{wf.size} vs reader \{rf.size}",
        })
      }
    }
    (@schema.Schema::Enum(we), @schema.Schema::Enum(re)) => {
      if !named_type_matches(we.name, we.fullname, re.name, re.ns, re.aliases) {
        issues.push({
          kind: NameMismatch,
          path,
          message: "enum name mismatch: writer '\{we.fullname}' vs reader '\{re.fullname}'",
        })
      }
      if re.default_symbol is None {
        for sym in we.symbols {
          if !re.symbols.contains(sym) {
            issues.push({
              kind: MissingEnumSymbol,
              path,
              message: "writer enum symbol '\{sym}' missing in reader '\{re.fullname}' with no default",
            })
          }
        }
      }
    }
    (@schema.Schema::Record(wr), @schema.Schema::Record(rr)) => {
      let key = "\{wr.fullname}=>\{rr.fullname}"
      if visited.contains(key) {
        return
      }
      visited[key] = true
      if !named_type_matches(wr.name, wr.fullname, rr.name, rr.ns, rr.aliases) {
        issues.push({
          kind: NameMismatch,
          path,
          message: "record name mismatch: writer '\{wr.fullname}' vs reader '\{rr.fullname}'",
        })
      }
      check_fields_compat_inner(
        wr.fields,
        rr.fields,
        writer_registry,
        reader_registry,
        path,
        visited,
        issues,
      )
    }
    _ =>
      issues.push({
        kind: TypeMismatch,
        path,
        message: "incompatible writer and reader schema types",
      })
  }
}

///|
/// Checks whether a reader schema can resolve data written by a writer schema
/// per Apache Avro 1.12.0 schema resolution rules. Returns all compatibility issues found.
pub fn check_schema_compatibility(
  writer : @schema.Schema,
  reader : @schema.Schema,
  writer_registry~ : Map[String, @schema.Schema] = Map([]),
  reader_registry~ : Map[String, @schema.Schema] = Map([]),
) -> Array[CompatibilityIssue] {
  let issues : Array[CompatibilityIssue] = []
  let visited : Map[String, Bool] = Map([])
  check_schema_compat_inner(
    writer, reader, writer_registry, reader_registry, "$", visited, issues,
  )
  issues
}

///|
/// Checks whether an RPC client protocol is compatible with a server protocol:
/// verifies every client message exists on the server, one-way flags agree,
/// request schemas are compatible (client -> server), and response/error schemas
/// are compatible (server -> client).
pub fn check_protocol_compatibility(
  client : Protocol,
  server : Protocol,
) -> Array[CompatibilityIssue] {
  let issues : Array[CompatibilityIssue] = []
  for mname in client.message_order {
    let cmsg = match client.messages.get(mname) {
      Some(m) => m
      None => continue
    }
    let smsg = match server.messages.get(mname) {
      Some(m) => m
      None => {
        issues.push({
          kind: MissingMessage,
          path: "messages.\{mname}",
          message: "message '\{mname}' declared by client is missing on server",
        })
        continue
      }
    }
    if cmsg.one_way != smsg.one_way {
      issues.push({
        kind: OneWayMismatch,
        path: "messages.\{mname}.one-way",
        message: "one-way mismatch for message '\{mname}': client=\{cmsg.one_way}, server=\{smsg.one_way}",
      })
    }
    // Request: client writes -> server reads
    let req_visited : Map[String, Bool] = Map([])
    check_fields_compat_inner(
      cmsg.request,
      smsg.request,
      client.type_registry,
      server.type_registry,
      "messages.\{mname}.request",
      req_visited,
      issues,
    )
    if !cmsg.one_way && !smsg.one_way {
      // Response: server writes -> client reads
      let resp_visited : Map[String, Bool] = Map([])
      check_schema_compat_inner(
        smsg.response,
        cmsg.response,
        server.type_registry,
        client.type_registry,
        "messages.\{mname}.response",
        resp_visited,
        issues,
      )
      // Errors: server writes -> client reads
      let err_visited : Map[String, Bool] = Map([])
      check_schema_compat_inner(
        smsg.effective_errors,
        cmsg.effective_errors,
        server.type_registry,
        client.type_registry,
        "messages.\{mname}.errors",
        err_visited,
        issues,
      )
    }
  }
  issues
}
