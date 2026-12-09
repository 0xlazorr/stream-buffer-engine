use std::process::ExitCode;
use std::sync::atomic::Ordering;
use std::time::Instant;

use clap::Parser;
use stream_buffer_engine::{
    EngineConfig, ProtocolDecoder, StreamEngine, HEADER_SIZE, MAX_RING_BUFFER_CAPACITY,
};

#[derive(Parser, Debug)]
#[command(author = "0xlazorr", version = "0.1.0", about = "High-Throughput Stream Engine")]
struct Args {
    #[arg(short, long, default_value_t = 50_000)]
    frames: usize,

    #[arg(short, long, default_value_t = 256)]
    payload_size: usize,
}

#[tokio::main]
async fn main() -> ExitCode {
    let _ = tracing_subscriber::fmt().try_init();

    let args = Args::parse();
    let max_payload_size = MAX_RING_BUFFER_CAPACITY - HEADER_SIZE;
    if args.payload_size > max_payload_size {
        eprintln!(
            "Error: payload size {} exceeds maximum allowed {} bytes",
            args.payload_size, max_payload_size
        );
        return ExitCode::FAILURE;
    }

    println!(
        "🚀 Starting Stream Engine Benchmark: {} frames ({} bytes/payload)",
        args.frames, args.payload_size
    );

    let default_cfg = EngineConfig::default();
    let required_capacity = match args.payload_size.checked_add(HEADER_SIZE) {
        Some(cap) => cap,
        None => {
            eprintln!("Error: payload size arithmetic overflow");
            return ExitCode::FAILURE;
        }
    };
    let config = EngineConfig {
        buffer_capacity: default_cfg.buffer_capacity.max(required_capacity),
        worker_channels: default_cfg.worker_channels,
    };

    let (engine, mut rx, stats) = match StreamEngine::try_new(config) {
        Ok(components) => components,
        Err(err) => {
            eprintln!("Error: failed to initialize stream engine: {}", err);
            return ExitCode::FAILURE;
        }
    };

    let consumer = tokio::spawn(async move {
        let mut count = 0usize;
        while rx.recv().await.is_some() {
            count = count.saturating_add(1);
        }
        count
    });

    let sample = vec![0xABu8; args.payload_size];
    let wire = match ProtocolDecoder::try_encode_with_limit(1, &sample, max_payload_size) {
        Ok(encoded) => encoded,
        Err(err) => {
            eprintln!("Error: failed to encode benchmark frame: {}", err);
            engine.stop().await;
            drop(engine);
            let _ = consumer.await;
            return ExitCode::FAILURE;
        }
    };
    let mut ring = engine.create_ring_buffer();

    let start = Instant::now();
    for frame_idx in 0..args.frames {
        if let Err(err) = engine.ingest_chunk(&mut ring, &wire).await {
            eprintln!("Error: ingestion failed at frame {}: {}", frame_idx, err);
            engine.stop().await;
            drop(engine);
            let _ = consumer.await;
            return ExitCode::FAILURE;
        }
    }
    engine.stop().await;
    drop(engine);

    let consumed = match consumer.await {
        Ok(count) => count,
        Err(err) => {
            eprintln!("Error: consumer task failed: {}", err);
            return ExitCode::FAILURE;
        }
    };
    let elapsed = start.elapsed();
    let bytes_processed = stats.bytes_processed.load(Ordering::Relaxed);
    let frames_processed = stats.frames_processed.load(Ordering::Relaxed);
    let decode_errors = stats.decode_errors.load(Ordering::Relaxed);
    println!(
        "✅ Benchmark finished: {} frames consumed ({} processed, {} bytes, {} errors) in {:.3?}",
        consumed, frames_processed, bytes_processed, decode_errors, elapsed
    );

    ExitCode::SUCCESS
}
