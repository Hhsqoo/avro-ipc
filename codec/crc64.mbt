///|
/// Official Apache Avro 1.12.0 CRC-64-AVRO Rabin fingerprint empty value and polynomial.
pub const CRC64_AVRO_EMPTY : UInt64 = 0xc15d213aa4d7a795UL

///|
fn build_crc64_table() -> FixedArray[UInt64] {
  let table : FixedArray[UInt64] = FixedArray::make(256, 0UL)
  for i in 0..<256 {
    let mut fp = i.to_uint64()
    for _ in 0..<8 {
      let mask = 0UL - (fp & 1UL)
      fp = (fp >> 1) ^ (CRC64_AVRO_EMPTY & mask)
    }
    table[i] = fp
  }
  table
}

///|
let crc64_table : FixedArray[UInt64] = build_crc64_table()

///|
/// Computes the Apache Avro 1.12.0 CRC-64-AVRO Rabin fingerprint of raw bytes.
pub fn crc64_avro(data : Bytes) -> UInt64 {
  let mut fp = CRC64_AVRO_EMPTY
  for i in 0..<data.length() {
    let idx = ((fp ^ data[i].to_uint64()) & 0xFFUL).to_int()
    fp = (fp >> 8) ^ crc64_table[idx]
  }
  fp
}

///|
/// Computes the Apache Avro 1.12.0 CRC-64-AVRO Rabin fingerprint of a UTF-8 string.
pub fn crc64_avro_string(text : String) -> UInt64 {
  crc64_avro(@utf8.encode(text))
}

///|
/// Encodes a UInt64 as 8 little-endian bytes (used by Avro Single-Object Encoding).
pub fn u64_to_le_bytes(v : UInt64) -> Bytes {
  let out : FixedArray[Byte] = FixedArray::make(8, b'\x00')
  for i in 0..<8 {
    out[i] = ((v >> (i * 8)) & 0xFFUL).to_byte()
  }
  Bytes::from_array(out)
}

///|
/// Decodes 8 little-endian bytes starting at offset into a UInt64.
pub fn le_bytes_to_u64(
  data : Bytes,
  offset~ : Int32 = 0,
) -> UInt64 raise CodecError {
  if offset < 0 || data.length() - offset < 8 {
    raise UnexpectedEof("expected 8 bytes for little-endian UInt64")
  }
  let mut acc = 0UL
  for i in 0..<8 {
    acc = acc | (data[offset + i].to_uint64() << (i * 8))
  }
  acc
}
