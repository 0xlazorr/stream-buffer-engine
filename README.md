# stream-buffer-engine

Zero-copy network stream processor and binary frame parser written in Rust with Tokio and Bytes.

## Architecture

Reuses byte buffers via `bytes::BytesMut`, parses 10-byte framed headers (`0xAA55` magic, stream ID, payload length, CRC32 checksum), and dispatches frames over bounded `tokio::sync::mpsc` channels.

## Usage

```bash
cargo build --release
cargo run --release -- --frames 200000 --payload-size 512
```

## License

MIT License. Maintained by [0xlazorr](https://github.com/0xlazorr).
