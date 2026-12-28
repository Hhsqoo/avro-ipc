///|
test "bench framing 1KB multi-chunk encode/decode" (b : @bench.T) {
  let payload = Bytes::make(1024, b'\x5A')
  let limits = @framing.FrameLimits::default()
  b.bench(fn() {
    let framed = @framing.encode_frame_chunked(payload, 256) catch { _ => b"" }
    let decoded = @framing.decode_frame_with_limits(framed, limits) catch {
      _ => b""
    }
    b.keep(decoded.length())
  })
}

///|
test "bench framing 64KB multi-chunk encode/decode" (b : @bench.T) {
  let payload = Bytes::make(65536, b'\x5A')
  let limits = @framing.FrameLimits::default()
  b.bench(fn() {
    let framed = @framing.encode_frame_chunked(payload, 4096) catch { _ => b"" }
    let decoded = @framing.decode_frame_with_limits(framed, limits) catch {
      _ => b""
    }
    b.keep(decoded.length())
  })
}
