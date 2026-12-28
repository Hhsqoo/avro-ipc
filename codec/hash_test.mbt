///|
test "crc64_avro official Apache Avro spec vectors" {
  // Empty input equals EMPTY64 polynomial constant
  assert_eq(@codec.crc64_avro(b""), 0xc15d213aa4d7a795UL)
  // Official Apache Avro SchemaNormalization test vectors (share/test/data/schema-tests.txt)
  assert_eq(@codec.crc64_avro_string("\"null\""), 0x63dd24e7cc258f8aUL)
  assert_eq(@codec.crc64_avro_string("\"boolean\""), 0x9f42fc78a4d4f764UL)
  assert_eq(@codec.crc64_avro_string("\"int\""), 0x7275d51a3f395c8fUL)
  assert_eq(@codec.crc64_avro_string("\"long\""), 0xd054e14493f41db7UL)
  assert_eq(@codec.crc64_avro_string("\"float\""), 0x4d7c02cb3ea8d790UL)
  assert_eq(@codec.crc64_avro_string("\"double\""), 0x8e7535c032ab957eUL)
  assert_eq(@codec.crc64_avro_string("\"bytes\""), 0x4fc016dac3201965UL)
  assert_eq(@codec.crc64_avro_string("\"string\""), 0x8f014872634503c7UL)
  // Little-endian round-trip
  let le = @codec.u64_to_le_bytes(0x63dd24e7cc258f8aUL)
  assert_eq(le.length(), 8)
  assert_eq(@codec.le_bytes_to_u64(le), 0x63dd24e7cc258f8aUL)
}

///|
test "sha256 NIST FIPS 180-4 test vectors" {
  assert_eq(
    @codec.bytes_to_hex(@codec.sha256_string("")),
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  )
  assert_eq(
    @codec.bytes_to_hex(@codec.sha256_string("abc")),
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
  )
  assert_eq(
    @codec.bytes_to_hex(
      @codec.sha256_string(
        "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
      ),
    ),
    "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
  )
  // Multi-block input (> 64 bytes)
  assert_eq(
    @codec.bytes_to_hex(
      @codec.sha256_string(
        "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu",
      ),
    ),
    "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1",
  )
}
