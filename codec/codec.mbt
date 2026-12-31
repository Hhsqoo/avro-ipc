///|
/// Errors produced during Avro binary primitive encoding or decoding.
#derive(Eq, Debug)
pub(all) suberror CodecError {
  UnexpectedEof(String)
  InvalidVarint(String)
  NegativeLength(Int64)
  InvalidBoolean(Byte)
  InvalidUtf8(String)
  TrailingBytes(Int32)
  LengthOverflow(Int64)
}

///|
/// Streaming binary encoder for Avro primitive types.
pub struct Encoder {
  buf : Buffer
}

///|
/// Creates an empty encoder with an initial buffer capacity of `size_hint` bytes (64 by default).
pub fn Encoder::new(size_hint~ : Int32 = 64) -> Encoder {
  { buf: Buffer(capacity=size_hint), }
}

///|
/// Returns the bytes written to this encoder so far.
pub fn Encoder::to_bytes(self : Encoder) -> Bytes {
  self.buf.to_bytes()
}

///|
/// Returns the number of bytes written to this encoder so far.
pub fn Encoder::length(self : Encoder) -> Int32 {
  self.buf.length()
}

///|
/// Encodes an Avro null value, which occupies zero bytes.
pub fn Encoder::write_null(self : Encoder) -> Unit {
  ignore(self)
}

///|
/// Appends a single raw byte without a length prefix.
pub fn Encoder::write_byte(self : Encoder, b : Byte) -> Unit {
  self.buf.write_byte(b)
}

///|
/// Appends raw bytes without writing a length prefix.
pub fn Encoder::write_raw_bytes(self : Encoder, data : Bytes) -> Unit {
  self.buf.write_bytesview(data)
}

///|
/// Encodes an Avro boolean as a single byte: `0x01` for true and `0x00` for false.
pub fn Encoder::write_bool(self : Encoder, v : Bool) -> Unit {
  self.buf.write_byte(if v { b'\x01' } else { b'\x00' })
}

///|
/// Encodes a 32-bit integer using Avro zigzag encoding and a base-128 varint.
pub fn Encoder::write_int(self : Encoder, v : Int32) -> Unit {
  let u = v.reinterpret_as_uint()
  let shifted = (u << 1) ^ (v >> 31).reinterpret_as_uint()
  let mut n = shifted
  while n >= 0x80U {
    self.buf.write_byte(((n & 0x7FU) | 0x80U).to_byte())
    n = n >> 7
  }
  self.buf.write_byte(n.to_byte())
}

///|
/// Encodes a 64-bit integer using Avro zigzag encoding and a base-128 varint.
pub fn Encoder::write_long(self : Encoder, v : Int64) -> Unit {
  let u = v.reinterpret_as_uint64()
  let shifted = (u << 1) ^ (v >> 63).reinterpret_as_uint64()
  let mut n = shifted
  while n >= 0x80UL {
    self.buf.write_byte(((n & 0x7FUL) | 0x80UL).to_byte())
    n = n >> 7
  }
  self.buf.write_byte(n.to_byte())
}

///|
/// Encodes a 32-bit IEEE 754 floating-point value as four little-endian bytes.
pub fn Encoder::write_float(self : Encoder, v : Float) -> Unit {
  let bits = v.reinterpret_as_uint()
  self.buf.write_byte((bits & 0xFFU).to_byte())
  self.buf.write_byte(((bits >> 8) & 0xFFU).to_byte())
  self.buf.write_byte(((bits >> 16) & 0xFFU).to_byte())
  self.buf.write_byte(((bits >> 24) & 0xFFU).to_byte())
}

///|
/// Encodes a 64-bit IEEE 754 floating-point value as eight little-endian bytes.
pub fn Encoder::write_double(self : Encoder, v : Double) -> Unit {
  let bits = v.reinterpret_as_uint64()
  for i in 0..<8 {
    self.buf.write_byte(((bits >> (i * 8)) & 0xFFUL).to_byte())
  }
}

///|
/// Encodes Avro bytes as a length prefix followed by the byte contents.
pub fn Encoder::write_bytes(self : Encoder, v : Bytes) -> Unit {
  self.write_long(v.length().to_int64())
  self.buf.write_bytesview(v)
}

///|
/// Encodes a string as length-prefixed UTF-8 bytes.
pub fn Encoder::write_string(self : Encoder, v : String) -> Unit {
  let utf8 = @utf8.encode(v)
  self.write_bytes(utf8)
}

///|
/// Encodes an Avro fixed value by writing its bytes directly, without a length prefix.
pub fn Encoder::write_fixed(self : Encoder, v : Bytes) -> Unit {
  self.buf.write_bytesview(v)
}

///|
/// Bounds-checked binary decoder for Avro primitive types.
pub struct Decoder {
  data : Bytes
  mut pos : Int32
}

///|
/// Creates a decoder positioned at the beginning of `data`.
pub fn Decoder::new(data : Bytes) -> Decoder {
  { data, pos: 0, }
}

///|
/// Returns the current zero-based byte offset in the input.
pub fn Decoder::position(self : Decoder) -> Int32 {
  self.pos
}

///|
/// Returns the number of unread bytes remaining in the input.
pub fn Decoder::remaining(self : Decoder) -> Int32 {
  self.data.length() - self.pos
}

///|
/// Raises `TrailingBytes` if any unread bytes remain.
pub fn Decoder::ensure_eof(self : Decoder) -> Unit raise CodecError {
  let rem = self.remaining()
  if rem != 0 {
    raise TrailingBytes(rem)
  }
}

///|
/// Decodes an Avro null value without consuming any bytes.
pub fn Decoder::read_null(self : Decoder) -> Unit {
  ignore(self)
}

///|
/// Reads a single raw byte, or raises `UnexpectedEof` if the input is exhausted.
pub fn Decoder::read_byte(self : Decoder) -> Byte raise CodecError {
  if self.pos >= self.data.length() {
    raise UnexpectedEof("expected 1 byte")
  }
  let b = self.data[self.pos]
  self.pos += 1
  b
}

///|
/// Reads an Avro boolean, raising `InvalidBoolean` for any byte other than `0x00` or `0x01`.
pub fn Decoder::read_bool(self : Decoder) -> Bool raise CodecError {
  let b = self.read_byte()
  if b == b'\x00' {
    false
  } else if b == b'\x01' {
    true
  } else {
    raise InvalidBoolean(b)
  }
}

///|
/// Reads a zigzag-encoded 32-bit integer from a varint of at most five bytes.
pub fn Decoder::read_int(self : Decoder) -> Int32 raise CodecError {
  let mut result = 0U
  let mut shift = 0
  while true {
    let b = self.read_byte().to_uint()
    if shift == 28 && (b & 0xF0U) != 0U {
      raise InvalidVarint("32-bit varint overflow")
    }
    result = result | ((b & 0x7FU) << shift)
    if (b & 0x80U) == 0U {
      break
    }
    shift += 7
    if shift > 28 {
      raise InvalidVarint("32-bit varint exceeds 5 bytes")
    }
  }
  let decoded = (result >> 1) ^ (0U - (result & 1U))
  decoded.reinterpret_as_int()
}

///|
/// Reads a zigzag-encoded 64-bit integer from a varint of at most ten bytes.
pub fn Decoder::read_long(self : Decoder) -> Int64 raise CodecError {
  let mut result = 0UL
  let mut shift = 0
  while true {
    let b = self.read_byte().to_uint64()
    if shift == 63 && (b & 0xFEUL) != 0UL {
      raise InvalidVarint("64-bit varint overflow")
    }
    result = result | ((b & 0x7FUL) << shift)
    if (b & 0x80UL) == 0UL {
      break
    }
    shift += 7
    if shift > 63 {
      raise InvalidVarint("64-bit varint exceeds 10 bytes")
    }
  }
  let decoded = (result >> 1) ^ (0UL - (result & 1UL))
  decoded.reinterpret_as_int64()
}

///|
/// Reads a 32-bit IEEE 754 floating-point value from four little-endian bytes.
pub fn Decoder::read_float(self : Decoder) -> Float raise CodecError {
  if self.remaining() < 4 {
    raise UnexpectedEof("expected 4 bytes for float")
  }
  let b0 = self.data[self.pos].to_uint()
  let b1 = self.data[self.pos + 1].to_uint()
  let b2 = self.data[self.pos + 2].to_uint()
  let b3 = self.data[self.pos + 3].to_uint()
  self.pos += 4
  let bits = b0 | (b1 << 8) | (b2 << 16) | (b3 << 24)
  Float::reinterpret_from_uint(bits)
}

///|
/// Reads a 64-bit IEEE 754 floating-point value from eight little-endian bytes.
pub fn Decoder::read_double(self : Decoder) -> Double raise CodecError {
  if self.remaining() < 8 {
    raise UnexpectedEof("expected 8 bytes for double")
  }
  let mut bits = 0UL
  for i in 0..<8 {
    bits = bits | (self.data[self.pos + i].to_uint64() << (i * 8))
  }
  self.pos += 8
  bits.reinterpret_as_double()
}

///|
/// Reads exactly `size` raw bytes without consuming a length prefix; `size` must be non-negative.
pub fn Decoder::read_fixed(
  self : Decoder,
  size : Int32,
) -> Bytes raise CodecError {
  if size < 0 {
    raise NegativeLength(size.to_int64())
  }
  if self.remaining() < size {
    raise UnexpectedEof("expected {size} fixed bytes, have {self.remaining()}")
  }
  let out = self.data[self.pos:self.pos + size].to_owned()
  self.pos += size
  out
}

///|
/// Reads a length-prefixed Avro bytes value, rejecting negative, oversized, or truncated lengths.
pub fn Decoder::read_bytes(self : Decoder) -> Bytes raise CodecError {
  let len64 = self.read_long()
  if len64 < 0L {
    raise NegativeLength(len64)
  }
  if len64 > 2147483647L {
    raise LengthOverflow(len64)
  }
  self.read_fixed(len64.to_int())
}

///|
/// Reads a length-prefixed string and raises `InvalidUtf8` if its contents are not valid UTF-8.
pub fn Decoder::read_string(self : Decoder) -> String raise CodecError {
  let raw = self.read_bytes()
  @utf8.decode(raw) catch {
    _ => raise InvalidUtf8("malformed UTF-8 sequence")
  }
}

///|
/// Advances the decoder by `count` bytes without returning them.
/// Raises an error if `count` is negative or exceeds the remaining input.
pub fn Decoder::skip_bytes(
  self : Decoder,
  count : Int32,
) -> Unit raise CodecError {
  if count < 0 {
    raise NegativeLength(count.to_int64())
  }
  if self.remaining() < count {
    raise UnexpectedEof(
      "expected {count} bytes to skip, have {self.remaining()}",
    )
  }
  self.pos += count
}
