///|
let md5_s : FixedArray[Int32] = [
  7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9,
  14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
  4, 11, 16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
]

///|
let md5_k : FixedArray[UInt32] = [
  0xd76aa478U, 0xe8c7b756U, 0x242070dbU, 0xc1bdceeeU, 0xf57c0fafU, 0x4787c62aU, 0xa8304613U,
  0xfd469501U, 0x698098d8U, 0x8b44f7afU, 0xffff5bb1U, 0x895cd7beU, 0x6b901122U, 0xfd987193U,
  0xa679438eU, 0x49b40821U, 0xf61e2562U, 0xc040b340U, 0x265e5a51U, 0xe9b6c7aaU, 0xd62f105dU,
  0x02441453U, 0xd8a1e681U, 0xe7d3fbc8U, 0x21e1cde6U, 0xc33707d6U, 0xf4d50d87U, 0x455a14edU,
  0xa9e3e905U, 0xfcefa3f8U, 0x676f02d9U, 0x8d2a4c8aU, 0xfffa3942U, 0x8771f681U, 0x6d9d6122U,
  0xfde5380cU, 0xa4beea44U, 0x4bdecfa9U, 0xf6bb4b60U, 0xbebfbc70U, 0x289b7ec6U, 0xeaa127faU,
  0xd4ef3085U, 0x04881d05U, 0xd9d4d039U, 0xe6db99e5U, 0x1fa27cf8U, 0xc4ac5665U, 0xf4292244U,
  0x432aff97U, 0xab9423a7U, 0xfc93a039U, 0x655b59c3U, 0x8f0ccc92U, 0xffeff47dU, 0x85845dd1U,
  0x6fa87e4fU, 0xfe2ce6e0U, 0xa3014314U, 0x4e0811a1U, 0xf7537e82U, 0xbd3af235U, 0x2ad7d2bbU,
  0xeb86d391U,
]

///|
fn rotl32(x : UInt32, c : Int32) -> UInt32 {
  (x << c) | (x >> (32 - c))
}

///|
fn read_u32_le(data : FixedArray[Byte], offset : Int32) -> UInt32 {
  data[offset].to_uint() |
  (data[offset + 1].to_uint() << 8) |
  (data[offset + 2].to_uint() << 16) |
  (data[offset + 3].to_uint() << 24)
}

///|
fn write_u32_le(out : FixedArray[Byte], offset : Int32, v : UInt32) -> Unit {
  out[offset] = (v & 0xFFU).to_byte()
  out[offset + 1] = ((v >> 8) & 0xFFU).to_byte()
  out[offset + 2] = ((v >> 16) & 0xFFU).to_byte()
  out[offset + 3] = ((v >> 24) & 0xFFU).to_byte()
}

///|
/// Computes the 16-byte RFC 1321 MD5 digest of `data`.
pub fn md5(data : Bytes) -> Bytes {
  let msg_len = data.length()
  let rem = msg_len % 64
  let pad_len = if rem < 56 { 56 - rem } else { 120 - rem }
  let total_len = msg_len + pad_len + 8
  let padded : FixedArray[Byte] = FixedArray::make(total_len, b'\x00')
  for i in 0..<msg_len {
    padded[i] = data[i]
  }
  padded[msg_len] = b'\x80'
  let bit_len = msg_len.to_uint64() * 8UL
  for i in 0..<8 {
    padded[total_len - 8 + i] = ((bit_len >> (i * 8)) & 0xFFUL).to_byte()
  }
  let mut a0 = 0x67452301U
  let mut b0 = 0xefcdab89U
  let mut c0 = 0x98badcfeU
  let mut d0 = 0x10325476U
  let m : FixedArray[UInt32] = FixedArray::make(16, 0U)
  let mut block = 0
  while block < total_len {
    for j in 0..<16 {
      m[j] = read_u32_le(padded, block + j * 4)
    }
    let mut a = a0
    let mut b = b0
    let mut c = c0
    let mut d = d0
    for i in 0..<64 {
      let mut f = 0U
      let mut g = 0
      if i < 16 {
        f = (b & c) | (b.lnot() & d)
        g = i
      } else if i < 32 {
        f = (d & b) | (d.lnot() & c)
        g = (5 * i + 1) % 16
      } else if i < 48 {
        f = b ^ c ^ d
        g = (3 * i + 5) % 16
      } else {
        f = c ^ (b | d.lnot())
        g = 7 * i % 16
      }
      f = f + a + md5_k[i] + m[g]
      a = d
      d = c
      c = b
      b = b + rotl32(f, md5_s[i])
    }
    a0 = a0 + a
    b0 = b0 + b
    c0 = c0 + c
    d0 = d0 + d
    block += 64
  }
  let digest : FixedArray[Byte] = FixedArray::make(16, b'\x00')
  write_u32_le(digest, 0, a0)
  write_u32_le(digest, 4, b0)
  write_u32_le(digest, 8, c0)
  write_u32_le(digest, 12, d0)
  Bytes::from_array(digest)
}

///|
/// Computes the 16-byte MD5 digest of the UTF-8 encoding of `text`.
pub fn md5_string(text : String) -> Bytes {
  md5(@utf8.encode(text))
}

///|
/// Converts bytes to a lowercase hexadecimal string with two characters per byte.
pub fn bytes_to_hex(data : Bytes) -> String {
  let digits = "0123456789abcdef"
  let sb = StringBuilder(capacity=data.length() * 2)
  for i in 0..<data.length() {
    let b = data[i].to_int()
    sb.write_char(digits[(b >> 4) & 0xF].unsafe_to_char())
    sb.write_char(digits[b & 0xF].unsafe_to_char())
  }
  sb.to_string()
}
