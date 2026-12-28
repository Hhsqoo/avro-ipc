///|
test "bench codec zigzag int/long roundtrip (100 values)" (b : @bench.T) {
  b.bench(fn() {
    let enc = @codec.Encoder::new(size_hint=512)
    for i in 0..<100 {
      let v = (i - 50) * 100003
      enc.write_int(v)
      enc.write_long(v.to_int64() * 1000003L)
    }
    let bytes = enc.to_bytes()
    let dec = @codec.Decoder::new(bytes)
    let mut acc : Int64 = 0L
    for _ in 0..<100 {
      let a = dec.read_int() catch { _ => 0 }
      let c = dec.read_long() catch { _ => 0L }
      acc = acc + a.to_int64() + c
    }
    b.keep(acc)
  })
}

///|
test "bench codec string/bytes roundtrip" (b : @bench.T) {
  let payload = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  let text = "apache-avro-1.12.0-rpc-moonbit-benchmark-payload-string-utf8"
  b.bench(fn() {
    let enc = @codec.Encoder::new(size_hint=256)
    enc.write_string(text)
    enc.write_bytes(payload)
    let raw = enc.to_bytes()
    let dec = @codec.Decoder::new(raw)
    let s = dec.read_string() catch { _ => "" }
    let bs = dec.read_bytes() catch { _ => b"" }
    b.keep(s.length() + bs.length())
  })
}

///|
test "bench codec md5 64B" (b : @bench.T) {
  let data = Bytes::make(64, b'\x41')
  b.bench(fn() { b.keep(@codec.md5(data)) })
}

///|
test "bench codec md5 4KB" (b : @bench.T) {
  let data = Bytes::make(4096, b'\x41')
  b.bench(fn() { b.keep(@codec.md5(data)) })
}

///|
test "bench codec crc64_avro 64B" (b : @bench.T) {
  let data = Bytes::make(64, b'\x42')
  b.bench(fn() { b.keep(@codec.crc64_avro(data)) })
}

///|
test "bench codec crc64_avro 4KB" (b : @bench.T) {
  let data = Bytes::make(4096, b'\x42')
  b.bench(fn() { b.keep(@codec.crc64_avro(data)) })
}

///|
test "bench codec sha256 64B" (b : @bench.T) {
  let data = Bytes::make(64, b'\x43')
  b.bench(fn() { b.keep(@codec.sha256(data)) })
}

///|
test "bench codec sha256 4KB" (b : @bench.T) {
  let data = Bytes::make(4096, b'\x43')
  b.bench(fn() { b.keep(@codec.sha256(data)) })
}
