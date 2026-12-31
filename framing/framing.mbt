///|
/// Errors produced during Avro 4-byte big-endian message framing.
#derive(Eq, Debug)
pub(all) suberror FramingError {
  InvalidChunkSize(Int32)
  InvalidBufferLength(Int32)
  TruncatedHeader(Int32)
  TruncatedPayload(Int32, Int32)
  MissingTerminator
  TrailingData(Int32)
  FrameLimitExceeded(String)
}

///|
fn write_u32_be(buf : Buffer, v : Int32) -> Unit {
  buf.write_byte(((v >> 24) & 0xFF).to_byte())
  buf.write_byte(((v >> 16) & 0xFF).to_byte())
  buf.write_byte(((v >> 8) & 0xFF).to_byte())
  buf.write_byte((v & 0xFF).to_byte())
}

///|
fn read_i32_be(data : Bytes, offset : Int32) -> Int32 {
  (data[offset].to_int() << 24) |
  (data[offset + 1].to_int() << 16) |
  (data[offset + 2].to_int() << 8) |
  data[offset + 3].to_int()
}

///|
/// Encodes a payload as a single length-prefixed Avro frame terminated by a zero-length buffer.
pub fn encode_frame(payload : Bytes) -> Bytes {
  let buf = Buffer(capacity=payload.length() + 8)
  if payload.length() > 0 {
    write_u32_be(buf, payload.length())
    buf.write_bytesview(payload)
  }
  write_u32_be(buf, 0)
  buf.to_bytes()
}

///|
/// Encodes a payload split across multiple buffers of at most max_chunk_size bytes each.
pub fn encode_frame_chunked(
  payload : Bytes,
  max_chunk_size : Int32,
) -> Bytes raise FramingError {
  if max_chunk_size <= 0 {
    raise InvalidChunkSize(max_chunk_size)
  }
  let buf = Buffer(capacity=payload.length() + 16)
  let mut offset = 0
  while offset < payload.length() {
    let rem = payload.length() - offset
    let chunk_len = if rem < max_chunk_size { rem } else { max_chunk_size }
    write_u32_be(buf, chunk_len)
    buf.write_bytesview(payload[offset:offset + chunk_len])
    offset += chunk_len
  }
  write_u32_be(buf, 0)
  buf.to_bytes()
}

///|
/// Encodes multiple buffers as a single Avro frame terminated by a zero-length header.
/// Each non-empty buffer is prefixed with its big-endian 32-bit length; empty buffers are omitted.
pub fn encode_frame_buffers(buffers : Array[Bytes]) -> Bytes {
  let mut total = 4
  for b in buffers {
    if b.length() > 0 {
      total += 4 + b.length()
    }
  }
  let buf = Buffer(capacity=total)
  for b in buffers {
    if b.length() > 0 {
      write_u32_be(buf, b.length())
      buf.write_bytesview(b)
    }
  }
  write_u32_be(buf, 0)
  buf.to_bytes()
}

///|
/// Decodes one Avro frame starting at `start_offset` and returns the concatenated payload
/// together with the offset immediately after the frame terminator.
pub fn decode_frame_from(
  data : Bytes,
  start_offset : Int32,
) -> (Bytes, Int32) raise FramingError {
  let out = Buffer(capacity=64)
  let mut pos = start_offset
  while true {
    if pos == data.length() {
      raise MissingTerminator
    }
    if data.length() - pos < 4 {
      raise TruncatedHeader(data.length() - pos)
    }
    let len = read_i32_be(data, pos)
    pos += 4
    if len < 0 {
      raise InvalidBufferLength(len)
    }
    if len == 0 {
      return (out.to_bytes(), pos)
    }
    if data.length() - pos < len {
      raise TruncatedPayload(len, data.length() - pos)
    }
    out.write_bytesview(data[pos:pos + len])
    pos += len
  }
  (out.to_bytes(), pos)
}

///|
/// Decodes a complete framed Avro message and rejects truncation, negative lengths, or trailing data.
pub fn decode_frame(data : Bytes) -> Bytes raise FramingError {
  let (payload, end_pos) = decode_frame_from(data, 0)
  if end_pos != data.length() {
    raise TrailingData(data.length() - end_pos)
  }
  payload
}

///|
/// Safety limits for decoding Avro length-prefixed frames from untrusted streams.
#derive(Eq, Debug)
pub(all) struct FrameLimits {
  max_frame_bytes : Int32
  max_chunk_bytes : Int32
  max_chunks : Int32
}

///|
/// Default frame limits: 16 MiB total frame, 4 MiB per chunk, 4096 chunks max.
pub fn FrameLimits::default() -> FrameLimits {
  {
    max_frame_bytes: 16 * 1024 * 1024,
    max_chunk_bytes: 4 * 1024 * 1024,
    max_chunks: 4096,
  }
}

///|
/// High frame limits for large trusted payloads.
pub fn FrameLimits::unlimited() -> FrameLimits {
  {
    max_frame_bytes: 256 * 1024 * 1024,
    max_chunk_bytes: 64 * 1024 * 1024,
    max_chunks: 65536,
  }
}

///|
/// Result of incremental frame decoding on a streaming byte buffer.
#derive(Eq, Debug)
pub(all) enum PartialFrameResult {
  Complete(Bytes, Int32)
  NeedMoreBytes(Int32)
}

///|
/// Decodes a framed Avro message starting at start_offset while enforcing FrameLimits.
pub fn decode_frame_from_with_limits(
  data : Bytes,
  start_offset : Int32,
  limits : FrameLimits,
) -> (Bytes, Int32) raise FramingError {
  let out = Buffer(capacity=64)
  let mut pos = start_offset
  let mut total_bytes = 0
  let mut chunk_count = 0
  while true {
    if pos == data.length() {
      raise MissingTerminator
    }
    if data.length() - pos < 4 {
      raise TruncatedHeader(data.length() - pos)
    }
    let len = read_i32_be(data, pos)
    pos += 4
    if len < 0 {
      raise InvalidBufferLength(len)
    }
    if len == 0 {
      return (out.to_bytes(), pos)
    }
    chunk_count += 1
    if chunk_count > limits.max_chunks {
      raise FrameLimitExceeded(
        "chunk count \{chunk_count} exceeds max_chunks \{limits.max_chunks}",
      )
    }
    if len > limits.max_chunk_bytes {
      raise FrameLimitExceeded(
        "chunk length \{len} exceeds max_chunk_bytes \{limits.max_chunk_bytes}",
      )
    }
    if total_bytes.to_int64() + len.to_int64() >
      limits.max_frame_bytes.to_int64() {
      raise FrameLimitExceeded(
        "frame size exceeds max_frame_bytes \{limits.max_frame_bytes}",
      )
    }
    if data.length() - pos < len {
      raise TruncatedPayload(len, data.length() - pos)
    }
    out.write_bytesview(data[pos:pos + len])
    pos += len
    total_bytes += len
  }
  (out.to_bytes(), pos)
}

///|
/// Decodes a complete framed Avro message while enforcing FrameLimits.
pub fn decode_frame_with_limits(
  data : Bytes,
  limits : FrameLimits,
) -> Bytes raise FramingError {
  let (payload, end_pos) = decode_frame_from_with_limits(data, 0, limits)
  if end_pos != data.length() {
    raise TrailingData(data.length() - end_pos)
  }
  payload
}

///|
/// Attempts to decode a single Avro frame from a streaming buffer starting at start_offset.
/// Returns NeedMoreBytes(hint) when the buffer is incomplete, or raises immediately on
/// negative lengths or FrameLimits violations before allocating large buffers.
pub fn try_decode_frame_with_limits(
  data : Bytes,
  start_offset : Int32,
  limits : FrameLimits,
) -> PartialFrameResult raise FramingError {
  let out = Buffer(capacity=64)
  let mut pos = start_offset
  let mut total_bytes = 0
  let mut chunk_count = 0
  while true {
    let rem = data.length() - pos
    if rem < 4 {
      return NeedMoreBytes(4 - rem)
    }
    let len = read_i32_be(data, pos)
    pos += 4
    if len < 0 {
      raise InvalidBufferLength(len)
    }
    if len == 0 {
      return Complete(out.to_bytes(), pos)
    }
    chunk_count += 1
    if chunk_count > limits.max_chunks {
      raise FrameLimitExceeded(
        "chunk count \{chunk_count} exceeds max_chunks \{limits.max_chunks}",
      )
    }
    if len > limits.max_chunk_bytes {
      raise FrameLimitExceeded(
        "chunk length \{len} exceeds max_chunk_bytes \{limits.max_chunk_bytes}",
      )
    }
    if total_bytes.to_int64() + len.to_int64() >
      limits.max_frame_bytes.to_int64() {
      raise FrameLimitExceeded(
        "frame size exceeds max_frame_bytes \{limits.max_frame_bytes}",
      )
    }
    let avail = data.length() - pos
    if avail < len {
      return NeedMoreBytes(len - avail)
    }
    out.write_bytesview(data[pos:pos + len])
    pos += len
    total_bytes += len
  }
  NeedMoreBytes(4)
}
