///|
test "codec int32 min/max and zigzag boundary roundtrip" {
  let vals : Array[Int32] = [
    0, -1, 1, -2, 2, -64, 63, -65, 64, 2147483647, -2147483648,
  ]
  let enc = @codec.Encoder::new()
  for v in vals {
    enc.write_int(v)
  }
  let dec = @codec.Decoder::new(enc.to_bytes())
  for v in vals {
    assert_eq(dec.read_int(), v)
  }
  dec.ensure_eof()
}

///|
test "codec int64 min/max and zigzag boundary roundtrip" {
  let vals : Array[Int64] = [
    0L, -1L, 1L, -2L, 2L, 9223372036854775807L, -9223372036854775808L,
  ]
  let enc = @codec.Encoder::new()
  for v in vals {
    enc.write_long(v)
  }
  let dec = @codec.Decoder::new(enc.to_bytes())
  for v in vals {
    assert_eq(dec.read_long(), v)
  }
  dec.ensure_eof()
}

///|
test "codec rejects overlong int32 and int64 varints" {
  // 6-byte varint for int32 (5th byte has continuation bit set)
  let bad_int = b"\x80\x80\x80\x80\x80\x01"
  let dec1 = @codec.Decoder::new(bad_int)
  let mut err1 = false
  ignore(
    dec1.read_int() catch {
      @codec.CodecError::InvalidVarint(_) => {
        err1 = true
        0
      }
      _ => 0
    },
  )
  assert_true(err1)

  // 11-byte varint for int64
  let bad_long = b"\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x01"
  let dec2 = @codec.Decoder::new(bad_long)
  let mut err2 = false
  ignore(
    dec2.read_long() catch {
      @codec.CodecError::InvalidVarint(_) => {
        err2 = true
        0L
      }
      _ => 0L
    },
  )
  assert_true(err2)
}

///|
test "codec rejects truncated varint and invalid boolean" {
  let dec1 = @codec.Decoder::new(b"\x80\x80")
  let mut eof_err = false
  ignore(
    dec1.read_int() catch {
      @codec.CodecError::UnexpectedEof(_) => {
        eof_err = true
        0
      }
      _ => 0
    },
  )
  assert_true(eof_err)

  let dec2 = @codec.Decoder::new(b"\x02")
  let mut bool_err = false
  ignore(
    dec2.read_bool() catch {
      @codec.CodecError::InvalidBoolean(b) => {
        bool_err = b == b'\x02'
        false
      }
      _ => false
    },
  )
  assert_true(bool_err)
}

///|
test "codec float and double special IEEE 754 values (-0.0, Inf, -Inf, NaN)" {
  let enc = @codec.Encoder::new()
  let neg_zero_f : Float = Float::from_double(-0.0)
  let pos_inf_d : Double = 1.0 / 0.0
  let neg_inf_d : Double = -1.0 / 0.0
  let nan_d : Double = 0.0 / 0.0
  enc.write_float(neg_zero_f)
  enc.write_double(-0.0)
  enc.write_double(pos_inf_d)
  enc.write_double(neg_inf_d)
  enc.write_double(nan_d)

  let dec = @codec.Decoder::new(enc.to_bytes())
  let rf = dec.read_float()
  assert_eq(rf.reinterpret_as_uint(), neg_zero_f.reinterpret_as_uint())
  let r_nz = dec.read_double()
  assert_eq(
    r_nz.reinterpret_as_uint64(),
    (-0.0 : Double).reinterpret_as_uint64(),
  )
  assert_eq(dec.read_double(), pos_inf_d)
  assert_eq(dec.read_double(), neg_inf_d)
  let r_nan = dec.read_double()
  assert_true(r_nan != r_nan)
  dec.ensure_eof()
}

///|
test "codec rejects invalid UTF-8 sequences in read_string" {
  let enc = @codec.Encoder::new()
  enc.write_bytes(b"\xFF\xFE\xC0\xAF")
  let dec = @codec.Decoder::new(enc.to_bytes())
  let mut utf8_err = false
  ignore(
    dec.read_string() catch {
      @codec.CodecError::InvalidUtf8(_) => {
        utf8_err = true
        ""
      }
      _ => ""
    },
  )
  assert_true(utf8_err)
}

///|
test "codec rejects negative bytes length and trailing bytes" {
  let enc = @codec.Encoder::new()
  enc.write_long(-5L)
  let dec = @codec.Decoder::new(enc.to_bytes())
  let mut neg_err = false
  ignore(
    dec.read_bytes() catch {
      @codec.CodecError::NegativeLength(n) => {
        neg_err = n == -5L
        b""
      }
      _ => b""
    },
  )
  assert_true(neg_err)

  let dec2 = @codec.Decoder::new(b"\x01\x00")
  assert_eq(dec2.read_bool(), true)
  let mut trail_err = false
  dec2.ensure_eof() catch {
    @codec.CodecError::TrailingBytes(n) => trail_err = n == 1
    _ => ()
  }
  assert_true(trail_err)
}

///|
test "codec le_bytes_to_u64 rejects truncated input and hash block boundaries" {
  let mut short_err = false
  ignore(
    @codec.le_bytes_to_u64(b"\x01\x02\x03") catch {
      @codec.CodecError::UnexpectedEof(_) => {
        short_err = true
        0UL
      }
      _ => 0UL
    },
  )
  assert_true(short_err)

  // Block-boundary lengths (55, 56, 63, 64, 65, 128) never panic and produce exact digest sizes
  let lens : Array[Int32] = [0, 55, 56, 63, 64, 65, 128]
  for n in lens {
    let buf = Bytes::make(n, b'\x61')
    assert_eq(@codec.md5(buf).length(), 16)
    assert_eq(@codec.sha256(buf).length(), 32)
    ignore(@codec.crc64_avro(buf))
  }
}

///|
test "codec unicode UTF-8 multibyte string roundtrip (CJK + emoji)" {
  let text = "Apache Avro 1.12.0 协议测试 🚀✨"
  let enc = @codec.Encoder::new()
  enc.write_string(text)
  let dec = @codec.Decoder::new(enc.to_bytes())
  assert_eq(dec.read_string(), text)
  dec.ensure_eof()
}

///|
test "codec skip_bytes and remaining position tracking" {
  let dec = @codec.Decoder::new(b"abcdefgh")
  assert_eq(dec.position(), 0)
  assert_eq(dec.remaining(), 8)
  dec.skip_bytes(3)
  assert_eq(dec.position(), 3)
  assert_eq(dec.read_fixed(2), b"de")
  assert_eq(dec.remaining(), 3)
  let mut err = false
  dec.skip_bytes(10) catch {
    @codec.CodecError::UnexpectedEof(_) => err = true
    _ => ()
  }
  assert_true(err)
}

///|
test "codec bytes_to_hex lowercase formatting" {
  assert_eq(@codec.bytes_to_hex(b"\x00\x0f\xa5\xff"), "000fa5ff")
  assert_eq(@codec.bytes_to_hex(b""), "")
}
