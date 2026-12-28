///|
test "check_schema_compatibility accepts promotions, defaults, and aliases" {
  let w = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"old_name\",\"type\":\"string\"}]}",
  )
  let r = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"name\",\"type\":\"string\",\"aliases\":[\"old_name\"]},{\"name\":\"role\",\"type\":\"string\",\"default\":\"guest\"}]}",
  )
  let issues = @protocol.check_schema_compatibility(w, r)
  assert_eq(issues.length(), 0)
}

///|
test "check_schema_compatibility detects missing default, narrowing, fixed size, enum symbol" {
  let w = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"Item\",\"fields\":[{\"name\":\"count\",\"type\":\"long\"}]}",
  )
  let r = @schema.parse_schema(
    "{\"type\":\"record\",\"name\":\"Item\",\"fields\":[{\"name\":\"count\",\"type\":\"int\"},{\"name\":\"required_extra\",\"type\":\"string\"}]}",
  )
  let issues = @protocol.check_schema_compatibility(w, r)
  assert_eq(issues.length(), 2)
  assert_eq(issues[0].kind, @protocol.CompatibilityIssueKind::TypeMismatch)
  assert_eq(issues[1].kind, @protocol.CompatibilityIssueKind::MissingDefault)

  let wf = @schema.parse_schema(
    "{\"type\":\"fixed\",\"name\":\"H\",\"size\":16}",
  )
  let rf = @schema.parse_schema(
    "{\"type\":\"fixed\",\"name\":\"H\",\"size\":32}",
  )
  let fissues = @protocol.check_schema_compatibility(wf, rf)
  assert_eq(fissues.length(), 1)
  assert_eq(
    fissues[0].kind,
    @protocol.CompatibilityIssueKind::FixedSizeMismatch,
  )

  let we = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\",\"B\"]}",
  )
  let re = @schema.parse_schema(
    "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"A\"]}",
  )
  let eissues = @protocol.check_schema_compatibility(we, re)
  assert_eq(eissues.length(), 1)
  assert_eq(
    eissues[0].kind,
    @protocol.CompatibilityIssueKind::MissingEnumSymbol,
  )
}

///|
test "check_protocol_compatibility verifies requests, responses, errors, and one-way" {
  let server_proto = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Calc",
      #|  "messages": {
      #|    "add": {
      #|      "request": [{"name": "a", "type": "long"}, {"name": "b", "type": "long"}],
      #|      "response": "int"
      #|    },
      #|    "notify": {
      #|      "request": [{"name": "msg", "type": "string"}],
      #|      "response": "null",
      #|      "one-way": true
      #|    }
      #|  }
      #|}
    ),
  )
  // Compatible evolved client: sends int->long, reads int->long
  let good_client = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Calc",
      #|  "messages": {
      #|    "add": {
      #|      "request": [{"name": "a", "type": "int"}, {"name": "b", "type": "int"}],
      #|      "response": "long"
      #|    },
      #|    "notify": {
      #|      "request": [{"name": "msg", "type": "string"}],
      #|      "response": "null",
      #|      "one-way": true
      #|    }
      #|  }
      #|}
    ),
  )
  assert_eq(
    @protocol.check_protocol_compatibility(good_client, server_proto).length(),
    0,
  )

  // Incompatible client: missing message + one-way mismatch
  let bad_client = @protocol.parse_protocol(
    (
      #|{
      #|  "protocol": "Calc",
      #|  "messages": {
      #|    "notify": {
      #|      "request": [{"name": "msg", "type": "string"}],
      #|      "response": "null"
      #|    },
      #|    "ghost": {
      #|      "request": [],
      #|      "response": "string"
      #|    }
      #|  }
      #|}
    ),
  )
  let bad_issues = @protocol.check_protocol_compatibility(
    bad_client, server_proto,
  )
  assert_eq(bad_issues.length(), 2)
}
