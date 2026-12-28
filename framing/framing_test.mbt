///|
test "single buffer, empty message, and arbitrary multi-buffer chunking" {
  // Empty message frames as 4 zero bytes
  let empty_framed = @framing.encode_frame(b"")
  assert_eq(empty_framed, b"\x00\x00\x00\x00")
  assert_eq(@framing.decode_frame(empty_framed), b"")

  // Single buffer roundtrip
  let msg = b"Apache Avro 1.12.0 IPC framing test payload!"
  let single = @framing.encode_frame(msg)
  assert_eq(@framing.decode_frame(single), msg)

  // Multi-buffer chunking with sizes 1, 3, 7, 16
  for chunk_size in [1, 3, 7, 16] {
    let chunked = @framing.encode_frame_chunked(msg, chunk_size)
    assert_eq(@framing.decode_frame(chunked), msg)
  }

  // Explicit uneven buffer list (including empty buffer skipped safely)
  let explicit = @framing.encode_frame_buffers([b"Avro", b"", b" ", b"IPC"])
  assert_eq(@framing.decode_frame(explicit), b"Avro IPC")
}

///|
test "back-to-back framed messages via decode_frame_from" {
  let f1 = @framing.encode_frame_chunked(b"first", 2)
  let f2 = @framing.encode_frame(b"second")
  let combined = Buffer(capacity=f1.length() + f2.length())
  combined.write_bytesview(f1)
  combined.write_bytesview(f2)
  let stream = combined.to_bytes()
  let (m1, next1) = @framing.decode_frame_from(stream, 0)
  assert_eq(m1, b"first")
  let (m2, next2) = @framing.decode_frame_from(stream, next1)
  assert_eq(m2, b"second")
  assert_eq(next2, stream.length())
}

///|
test "negative framing validation" {
  // Empty input (missing 0-length terminator)
  assert_true(
    (Ok(@framing.decode_frame(b"")) catch { e => Err(e) })
    is Err(@framing.MissingTerminator),
  )
  // Truncated header (only 2 bytes)
  assert_true(
    (Ok(@framing.decode_frame(b"\x00\x01")) catch { e => Err(e) })
    is Err(@framing.TruncatedHeader(2)),
  )
  // Truncated payload (claims 5 bytes, only 3 present)
  assert_true(
    (Ok(@framing.decode_frame(b"\x00\x00\x00\x05abc")) catch { e => Err(e) })
    is Err(@framing.TruncatedPayload(5, 3)),
  )
  // Missing zero-length terminator after valid buffer
  assert_true(
    (Ok(@framing.decode_frame(b"\x00\x00\x00\x02hi")) catch { e => Err(e) })
    is Err(@framing.MissingTerminator),
  )
  // Negative buffer length (high bit set: 0x80000001)
  assert_true(
    (Ok(@framing.decode_frame(b"\x80\x00\x00\x01\x00\x00\x00\x00")) catch {
      e => Err(e)
    })
    is Err(@framing.InvalidBufferLength(_)),
  )
  // Trailing data after terminator
  assert_true(
    (Ok(@framing.decode_frame(b"\x00\x00\x00\x00\xff")) catch { e => Err(e) })
    is Err(@framing.TrailingData(1)),
  )
  // Non-positive chunk size rejected
  assert_true(
    (Ok(@framing.encode_frame_chunked(b"abc", 0)) catch { e => Err(e) })
    is Err(@framing.InvalidChunkSize(0)),
  )
}

///|
test "frame limits reject oversized chunk, frame, and chunk count" {
  let limits : @framing.FrameLimits = {
    max_frame_bytes: 10,
    max_chunk_bytes: 6,
    max_chunks: 2,
  }
  // Oversized chunk
  let big_chunk = @framing.encode_frame(b"0123456")
  let mut err1 = false
  ignore(
    @framing.decode_frame_with_limits(big_chunk, limits) catch {
      @framing.FramingError::FrameLimitExceeded(_) => {
        err1 = true
        b""
      }
      _ => b""
    },
  )
  assert_true(err1)

  // Oversized total frame across 2 chunks (6 + 6 = 12 > 10)
  let big_frame = @framing.encode_frame_chunked(b"0123456789ab", 6)
  let mut err2 = false
  ignore(
    @framing.decode_frame_with_limits(big_frame, limits) catch {
      @framing.FramingError::FrameLimitExceeded(_) => {
        err2 = true
        b""
      }
      _ => b""
    },
  )
  assert_true(err2)

  // Too many chunks (3 chunks of 2 bytes > max_chunks 2)
  let many_chunks = @framing.encode_frame_chunked(b"abcdef", 2)
  let mut err3 = false
  ignore(
    @framing.decode_frame_with_limits(many_chunks, limits) catch {
      @framing.FramingError::FrameLimitExceeded(_) => {
        err3 = true
        b""
      }
      _ => b""
    },
  )
  assert_true(err3)
}

///|
test "try_decode_frame_with_limits supports incremental streaming" {
  let framed = @framing.encode_frame_chunked(b"hello-stream", 5)
  let limits = @framing.FrameLimits::default()
  // Partial header
  assert_eq(
    @framing.try_decode_frame_with_limits(framed[0:2].to_owned(), 0, limits),
    @framing.PartialFrameResult::NeedMoreBytes(2),
  )
  // Partial chunk payload
  assert_eq(
    @framing.try_decode_frame_with_limits(framed[0:6].to_owned(), 0, limits),
    @framing.PartialFrameResult::NeedMoreBytes(3),
  )
  // Complete frame with trailing next-frame bytes
  let combined = Buffer(capacity=framed.length() + 4)
  combined.write_bytesview(framed)
  combined.write_bytesview(b"\x00\x00\x00\x00")
  assert_eq(
    @framing.try_decode_frame_with_limits(combined.to_bytes(), 0, limits),
    @framing.PartialFrameResult::Complete(b"hello-stream", framed.length()),
  )
}
