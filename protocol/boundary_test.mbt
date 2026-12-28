///|
test "protocol rejects invalid one-way declarations (non-null response or declared errors)" {
  let bad1 =
    #|{"protocol":"P","messages":{"m":{"request":[],"response":"string","one-way":true}}}
  let mut e1 = false
  ignore(
    @protocol.parse_protocol(bad1) catch {
      _ => {
        e1 = true
        @protocol.parse_protocol("{\"protocol\":\"Ok\"}")
      }
    },
  )
  assert_true(e1)

  let bad2 =
    #|{"protocol":"P","messages":{"m":{"request":[],"response":"null","errors":["string"],"one-way":true}}}
  let mut e2 = false
  ignore(
    @protocol.parse_protocol(bad2) catch {
      _ => {
        e2 = true
        @protocol.parse_protocol("{\"protocol\":\"Ok\"}")
      }
    },
  )
  assert_true(e2)
}

///|
test "protocol JSON roundtrip preserves identical MD5 hash and ProtocolCache lookup" {
  let p1 = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Stable",
      #|  "namespace": "org.stable",
      #|  "types": [{"type": "fixed", "name": "H16", "size": 16}],
      #|  "messages": {"ping": {"request": [], "response": "H16"}}
      #|}
    ),
  )
  let p2 = @protocol.parse_protocol(p1.to_json_string())
  assert_eq(p1.md5, p2.md5)
  let cache = @protocol.ProtocolCache::new()
  cache.put(p1)
  assert_true(cache.contains(p1.md5))
  assert_eq(cache.size(), 1)
  assert_eq(cache.get(p2.md5).unwrap().fullname, "org.stable.Stable")
}

///|
test "compatibility checker handles recursive schemas without infinite loop" {
  let (w, wreg) = @schema.parse_schema_with_registry(
    "{\"type\":\"record\",\"name\":\"Tree\",\"fields\":[{\"name\":\"v\",\"type\":\"int\"},{\"name\":\"left\",\"type\":[\"null\",\"Tree\"]}]}",
  )
  let (r, rreg) = @schema.parse_schema_with_registry(
    "{\"type\":\"record\",\"name\":\"Tree\",\"fields\":[{\"name\":\"v\",\"type\":\"long\"},{\"name\":\"left\",\"type\":[\"null\",\"Tree\"]},{\"name\":\"right\",\"type\":[\"null\",\"Tree\"],\"default\":null}]}",
  )
  let issues = @protocol.check_schema_compatibility(
    w,
    r,
    writer_registry=wreg,
    reader_registry=rreg,
  )
  assert_eq(issues.length(), 0)
}

///|
test "compatibility checker detects union branch incompatibility and enum default compatibility" {
  let w_u = @schema.Schema::Union([@schema.Schema::Int, @schema.Schema::Boolean])
  let r_u = @schema.Schema::Union([@schema.Schema::Long, @schema.Schema::String])
  let u_issues = @protocol.check_schema_compatibility(w_u, r_u)
  assert_eq(u_issues.length(), 1)
  assert_eq(
    u_issues[0].kind,
    @protocol.CompatibilityIssueKind::UnionBranchIncompatible,
  )

  let w_e = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\"]}",
  )
  let r_e = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"FALLBACK\"],\"default\":\"FALLBACK\"}",
  )
  assert_eq(@protocol.check_schema_compatibility(w_e, r_e).length(), 0)
}

///|
test "protocol compatibility detects response narrowing and error union mismatch" {
  let srv = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Svc",
      #|  "types": [{"type": "error", "name": "E1", "fields": [{"name": "code", "type": "int"}]}],
      #|  "messages": {
      #|    "get": {"request": [], "response": "long", "errors": ["E1"]}
      #|  }
      #|}
    ),
  )
  let cli = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Svc",
      #|  "messages": {
      #|    "get": {"request": [], "response": "int"}
      #|  }
      #|}
    ),
  )
  let issues = @protocol.check_protocol_compatibility(cli, srv)
  // Both response narrowing (long->int) and server error E1 not in client errors
  assert_eq(issues.length(), 2)
}
