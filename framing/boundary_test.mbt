///|
test "framing empty payload and encode_frame_buffers with empty chunks" {
  let empty = @framing.encode_frame(b"")
  assert_eq(empty, b"\x00\x00\x00\x00")
  assert_eq(@framing.decode_frame(empty), b"")

  let multi = @framing.encode_frame_buffers([b"", b"ab", b"", b"cd", b""])
  assert_eq(@framing.decode_frame(multi), b"abcd")
}

///|
test "framing rejects invalid chunk sizes, negative lengths, and missing terminator" {
  let mut bad_cs = false
  ignore(
    @framing.encode_frame_chunked(b"abc", 0) catch {
      @framing.FramingError::InvalidChunkSize(0) => {
        bad_cs = true
        b""
      }
      _ => b""
    },
  )
  assert_true(bad_cs)

  // Negative buffer length 0xFFFFFFFF (-1)
  let mut neg_len = false
  ignore(
    @framing.decode_frame(b"\xFF\xFF\xFF\xFF") catch {
      @framing.FramingError::InvalidBufferLength(-1) => {
        neg_len = true
        b""
      }
      _ => b""
    },
  )
  assert_true(neg_len)

  // Missing zero terminator after valid chunk
  let mut no_term = false
  ignore(
    @framing.decode_frame(b"\x00\x00\x00\x02hi") catch {
      @framing.FramingError::MissingTerminator => {
        no_term = true
        b""
      }
      _ => b""
    },
  )
  assert_true(no_term)
}

///|
test "framing exact FrameLimits boundary succeeds and DoS header rejected before payload" {
  let limits : @framing.FrameLimits = {
    max_frame_bytes: 6,
    max_chunk_bytes: 3,
    max_chunks: 2,
  }
  let exact = @framing.encode_frame_chunked(b"abcdef", 3)
  assert_eq(@framing.decode_frame_with_limits(exact, limits), b"abcdef")

  // Malicious 0x7FFFFFFF length header with 0 payload bytes must raise FrameLimitExceeded immediately
  let dos_hdr = b"\x7F\xFF\xFF\xFF"
  let mut dos_rejected = false
  ignore(
    @framing.try_decode_frame_with_limits(dos_hdr, 0, limits) catch {
      @framing.FramingError::FrameLimitExceeded(_) => {
        dos_rejected = true
        @framing.PartialFrameResult::NeedMoreBytes(0)
      }
      _ => @framing.PartialFrameResult::NeedMoreBytes(0)
    },
  )
  assert_true(dos_rejected)
}

///|
test "framing back-to-back multi-frame stream decoding" {
  let f1 = @framing.encode_frame(b"frame-one")
  let f2 = @framing.encode_frame_chunked(b"frame-two-chunked", 4)
  let stream = Buffer(capacity=f1.length() + f2.length())
  stream.write_bytesview(f1)
  stream.write_bytesview(f2)
  let raw = stream.to_bytes()
  let limits = @framing.FrameLimits::default()
  let (p1, pos1) = @framing.decode_frame_from_with_limits(raw, 0, limits)
  assert_eq(p1, b"frame-one")
  let (p2, pos2) = @framing.decode_frame_from_with_limits(raw, pos1, limits)
  assert_eq(p2, b"frame-two-chunked")
  assert_eq(pos2, raw.length())
}
