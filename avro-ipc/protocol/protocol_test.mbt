// Copyright 2026 Hhsqoo
//
// Contains a test protocol definition adapted from Apache Avro's
// `share/test/schemas/simple.avpr` (https://github.com/apache/avro):
//
//   Apache Avro
//   Copyright 2010-2025 The Apache Software Foundation
//   This product includes software developed at
//   The Apache Software Foundation (https://www.apache.org/).
//
// Licensed under the Apache License, Version 2.0 (see LICENSE and NOTICE).

///|
let sample_simple_avpr : String =
  #|{
  #|  "namespace": "org.apache.avro.test",
  #|  "protocol": "Simple",
  #|  "doc": "Protocol used for testing.",
  #|  "types": [
  #|    {"name": "Kind", "type": "enum", "symbols": ["FOO","BAR","BAZ"]},
  #|    {"name": "MD5", "type": "fixed", "size": 16},
  #|    {"name": "TestRecord", "type": "record",
  #|     "fields": [
  #|       {"name": "name", "type": "string", "order": "ignore"},
  #|       {"name": "kind", "type": "Kind", "order": "descending"},
  #|       {"name": "hash", "type": "MD5"}
  #|     ]},
  #|    {"name": "TestError", "type": "error", "fields": [
  #|       {"name": "message", "type": "string"}
  #|     ]}
  #|  ],
  #|  "messages": {
  #|    "hello": {
  #|      "doc": "Send a greeting",
  #|      "request": [{"name": "greeting", "type": "string", "aliases": ["salute"]}],
  #|      "response": "string"
  #|    },
  #|    "echo": {
  #|      "request": [{"name": "record", "type": "TestRecord"}],
  #|      "response": "TestRecord"
  #|    },
  #|    "add": {
  #|      "request": [{"name": "arg1", "type": "int"}, {"name": "arg2", "type": "int"}],
  #|      "response": "int"
  #|    },
  #|    "error": {
  #|      "request": [],
  #|      "response": "null",
  #|      "errors": ["TestError"]
  #|    },
  #|    "ack": {
  #|      "request": [],
  #|      "response": "null",
  #|      "one-way": true
  #|    }
  #|  }
  #|}

///|
test "parse simple.avpr, effective error union, canonical JSON and MD5 cache" {
  let p = @protocol.parse_protocol(sample_simple_avpr)
  assert_eq(p.name, "Simple")
  assert_eq(p.ns, Some("org.apache.avro.test"))
  assert_eq(p.fullname, "org.apache.avro.test.Simple")
  assert_eq(p.types.length(), 4)
  assert_eq(p.md5.length(), 16)

  // Verify error message effective error union has "string" at index 0 and TestError at index 1
  let err_msg = p.get_message("error").unwrap()
  assert_eq(err_msg.declared_errors.length(), 1)
  match err_msg.effective_errors {
    @schema.Schema::Union(branches) => {
      assert_eq(branches.length(), 2)
      assert_eq(branches[0], @schema.Schema::String)
      match branches[1] {
        @schema.Schema::Record(r) => {
          assert_eq(r.is_error, true)
          assert_eq(r.fullname, "org.apache.avro.test.TestError")
        }
        _ => fail("expected error record at union index 1")
      }
    }
    _ => fail("expected union for effective_errors")
  }

  // Verify hello message effective error union is ["string"]
  let hello_msg = p.get_message("hello").unwrap()
  assert_eq(
    hello_msg.effective_errors,
    @schema.Schema::Union([@schema.Schema::String]),
  )

  // Re-parsing canonical JSON must produce identical MD5
  let p2 = @protocol.parse_protocol(p.to_json_string())
  assert_eq(p2.md5, p.md5)

  // Cache lookup
  let cache = @protocol.ProtocolCache::new()
  cache.put(p)
  assert_eq(cache.size(), 1)
  assert_true(cache.contains(p.md5))
  assert_eq(cache.get(p.md5).unwrap().fullname, p.fullname)
}

///|
test "reject invalid one-way protocols and forward references" {
  // one-way with non-null response
  let bad1 =
    #|{
    #|  "protocol": "Bad1",
    #|  "messages": {
    #|    "ping": {"request": [], "response": "int", "one-way": true}
    #|  }
    #|}
  assert_true(
    (Ok(@protocol.parse_protocol(bad1)) catch { e => Err(e) })
    is Err(@protocol.InvalidProtocol(_)),
  )

  // one-way with declared errors
  let bad2 =
    #|{
    #|  "protocol": "Bad2",
    #|  "types": [{"name": "E", "type": "error", "fields": [{"name": "m", "type": "string"}]}],
    #|  "messages": {
    #|    "ping": {"request": [], "response": "null", "errors": ["E"], "one-way": true}
    #|  }
    #|}
  assert_true(
    (Ok(@protocol.parse_protocol(bad2)) catch { e => Err(e) })
    is Err(@protocol.InvalidProtocol(_)),
  )

  // Forward reference not allowed
  let bad3 =
    #|{
    #|  "protocol": "Bad3",
    #|  "types": [
    #|    {"name": "A", "type": "record", "fields": [{"name": "b", "type": "B"}]},
    #|    {"name": "B", "type": "record", "fields": [{"name": "x", "type": "int"}]}
    #|  ]
    #|}
  assert_true(
    (Ok(@protocol.parse_protocol(bad3)) catch { e => Err(e) })
    is Err(@protocol.SchemaFailure(@schema.UnknownType(_))),
  )
}
