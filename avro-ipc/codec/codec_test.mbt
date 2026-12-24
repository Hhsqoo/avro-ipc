///|
test "zigzag int boundary roundtrip" {
  let samples : Array[Int32] = [
    0, -1, 1, -2, 2, -64, 63, 64, -65, 8191, -8192, 2147483647, -2147483648,
  ]
  for v in samples {
    let enc = @codec.Encoder::new()
    enc.write_int(v)
    let dec = @codec.Decoder::new(enc.to_bytes())
    assert_eq(dec.read_int(), v)
    dec.ensure_eof()
  }
  let enc = @codec.Encoder::new()
  enc.write_int(0)
  enc.write_int(-1)
  enc.write_int(1)
  enc.write_int(-2)
  enc.write_int(2)
  enc.write_int(-64)
  enc.write_int(64)
  assert_eq(enc.to_bytes(), b"\x00\x01\x02\x03\x04\x7f\x80\x01")
}

///|
test "zigzag long boundary roundtrip" {
  let samples : Array[Int64] = [
    0L, -1L, 1L, -2L, 2L, -64L, 64L, 9223372036854775807L, -9223372036854775808L,
  ]
  for v in samples {
    let enc = @codec.Encoder::new()
    enc.write_long(v)
    let dec = @codec.Decoder::new(enc.to_bytes())
    assert_eq(dec.read_long(), v)
    dec.ensure_eof()
  }
}

///|
test "primitives bool float double bytes string fixed" {
  let enc = @codec.Encoder::new()
  enc.write_null()
  enc.write_bool(false)
  enc.write_bool(true)
  enc.write_float(1.5)
  enc.write_double(-3.25)
  enc.write_bytes(b"\xde\xad\xbe\xef")
  enc.write_string("hello 世界")
  enc.write_fixed(b"0123456789012345")
  let dec = @codec.Decoder::new(enc.to_bytes())
  dec.read_null()
  assert_eq(dec.read_bool(), false)
  assert_eq(dec.read_bool(), true)
  assert_eq(dec.read_float(), (1.5 : Float))
  assert_eq(dec.read_double(), -3.25)
  assert_eq(dec.read_bytes(), b"\xde\xad\xbe\xef")
  assert_eq(dec.read_string(), "hello 世界")
  assert_eq(dec.read_fixed(16), b"0123456789012345")
  dec.ensure_eof()
}

///|
test "negative codec validation" {
  let d1 = @codec.Decoder::new(b"\x02")
  assert_true(
    (Ok(d1.read_bool()) catch { e => Err(e) }) is Err(@codec.InvalidBoolean(_)),
  )
  let d2 = @codec.Decoder::new(b"\x80")
  assert_true(
    (Ok(d2.read_int()) catch { e => Err(e) }) is Err(@codec.UnexpectedEof(_)),
  )
  let d3 = @codec.Decoder::new(b"\x80\x80\x80\x80\x10")
  assert_true(
    (Ok(d3.read_int()) catch { e => Err(e) }) is Err(@codec.InvalidVarint(_)),
  )
  let d4 = @codec.Decoder::new(b"\x80\x80\x80\x80\x80\x80\x80\x80\x80\x02")
  assert_true(
    (Ok(d4.read_long()) catch { e => Err(e) }) is Err(@codec.InvalidVarint(_)),
  )
  let d5 = @codec.Decoder::new(b"\x01")
  assert_true(
    (Ok(d5.read_bytes()) catch { e => Err(e) })
    is Err(@codec.NegativeLength(-1L)),
  )
  let enc = @codec.Encoder::new()
  enc.write_bytes(b"\xff\xfe")
  let d6 = @codec.Decoder::new(enc.to_bytes())
  assert_true(
    (Ok(d6.read_string()) catch { e => Err(e) }) is Err(@codec.InvalidUtf8(_)),
  )
  let d7 = @codec.Decoder::new(b"\x00\x01")
  assert_eq(d7.read_bool(), false)
  assert_true(
    (Ok(d7.ensure_eof()) catch { e => Err(e) }) is Err(@codec.TrailingBytes(1)),
  )
}

///|
test "rfc1321 md5 test vectors" {
  assert_eq(
    @codec.bytes_to_hex(@codec.md5_string("")),
    "d41d8cd98f00b204e9800998ecf8427e",
  )
  assert_eq(
    @codec.bytes_to_hex(@codec.md5_string("a")),
    "0cc175b9c0f1b6a831c399e269772661",
  )
  assert_eq(
    @codec.bytes_to_hex(@codec.md5_string("abc")),
    "900150983cd24fb0d6963f7d28e17f72",
  )
  assert_eq(
    @codec.bytes_to_hex(@codec.md5_string("message digest")),
    "f96b697d7cb7938d525a2f31aaf161d0",
  )
  assert_eq(
    @codec.bytes_to_hex(@codec.md5_string("abcdefghijklmnopqrstuvwxyz")),
    "c3fcd3d76192e4007dfb496cca67e13b",
  )
  assert_eq(
    @codec.bytes_to_hex(
      @codec.md5_string(
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
      ),
    ),
    "d174ab98d277d9f5a5611c2c9f419d9f",
  )
}
