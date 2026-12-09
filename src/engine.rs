use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use thiserror::Error;
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex};
use tracing::warn;

use crate::buffer::{RingBuffer, MAX_RING_BUFFER_CAPACITY};
use crate::protocol::{Frame, FrameDecoderStateMachine, ProtocolError, HEADER_SIZE};

pub const MIN_BUFFER_CAPACITY: usize = HEADER_SIZE;
pub const MAX_WORKER_CHANNELS: usize = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineStatus {
    Ready,
    Ingesting,
    Draining,
    Stopped,
}

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    #[error("Invalid engine configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("Invalid engine state transition: {from:?} -> {to:?}")]
    InvalidTransition {
        from: EngineStatus,
        to: EngineStatus,
    },
}

/// Explicit Finite State Machine governing the lifecycle of [`StreamEngine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineStateMachine {
    status: EngineStatus,
}

impl Default for EngineStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

impl EngineStateMachine {
    pub const fn new() -> Self {
        Self {
            status: EngineStatus::Ready,
        }
    }

    pub const fn status(&self) -> EngineStatus {
        self.status
    }

    /// Exhaustive transition table for [`EngineStatus`].
    pub const fn can_transition(from: EngineStatus, to: EngineStatus) -> bool {
        match (from, to) {
            (EngineStatus::Ready, EngineStatus::Ingesting)
            | (EngineStatus::Ready, EngineStatus::Draining)
            | (EngineStatus::Ready, EngineStatus::Stopped)
            | (EngineStatus::Ingesting, EngineStatus::Ready)
            | (EngineStatus::Ingesting, EngineStatus::Draining)
            | (EngineStatus::Ingesting, EngineStatus::Stopped)
            | (EngineStatus::Draining, EngineStatus::Stopped)
            | (EngineStatus::Stopped, EngineStatus::Stopped) => true,
            (EngineStatus::Ready, EngineStatus::Ready)
            | (EngineStatus::Ingesting, EngineStatus::Ingesting)
            | (EngineStatus::Draining, EngineStatus::Ready)
            | (EngineStatus::Draining, EngineStatus::Ingesting)
            | (EngineStatus::Draining, EngineStatus::Draining)
            | (EngineStatus::Stopped, EngineStatus::Ready)
            | (EngineStatus::Stopped, EngineStatus::Ingesting)
            | (EngineStatus::Stopped, EngineStatus::Draining) => false,
        }
    }

    pub fn transition(&mut self, next: EngineStatus) -> Result<EngineStatus, EngineError> {
        if Self::can_transition(self.status, next) {
            let prev = self.status;
            self.status = next;
            Ok(prev)
        } else {
            Err(EngineError::InvalidTransition {
                from: self.status,
                to: next,
            })
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    pub buffer_capacity: usize,
    pub worker_channels: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            buffer_capacity: 1024 * 1024 * 8,
            worker_channels: 10_000,
        }
    }
}

impl EngineConfig {
    pub fn validate(&self) -> Result<(), EngineError> {
        if self.buffer_capacity < MIN_BUFFER_CAPACITY {
            return Err(EngineError::InvalidConfig(
                "buffer_capacity must be at least HEADER_SIZE (10) bytes",
            ));
        }
        if self.buffer_capacity > MAX_RING_BUFFER_CAPACITY {
            return Err(EngineError::InvalidConfig(
                "buffer_capacity exceeds MAX_RING_BUFFER_CAPACITY",
            ));
        }
        if self.worker_channels == 0 {
            return Err(EngineError::InvalidConfig(
                "worker_channels must be greater than 0",
            ));
        }
        if self.worker_channels > MAX_WORKER_CHANNELS {
            return Err(EngineError::InvalidConfig(
                "worker_channels exceeds MAX_WORKER_CHANNELS",
            ));
        }
        Ok(())
    }

    fn sanitized(self) -> Self {
        Self {
            buffer_capacity: self
                .buffer_capacity
                .clamp(MIN_BUFFER_CAPACITY, MAX_RING_BUFFER_CAPACITY),
            worker_channels: self.worker_channels.clamp(1, MAX_WORKER_CHANNELS),
        }
    }
}

#[derive(Debug, Default)]
pub struct EngineStats {
    pub frames_processed: AtomicU64,
    pub bytes_processed: AtomicU64,
    pub decode_errors: AtomicU64,
    pub frames_dropped: AtomicU64,
}

/// RAII guard ensuring `Ingesting -> Ready` transition on early errors or async cancellation
/// without overwriting `Draining` or `Stopped`.
struct IngestGuard<'a> {
    state: &'a Mutex<EngineStateMachine>,
}

impl<'a> IngestGuard<'a> {
    fn new(state: &'a Mutex<EngineStateMachine>) -> Self {
        Self { state }
    }
}

impl Drop for IngestGuard<'_> {
    fn drop(&mut self) {
        let mut sm = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if sm.status() == EngineStatus::Ingesting {
            let _ = sm.transition(EngineStatus::Ready);
        }
    }
}

pub struct StreamEngine {
    config: EngineConfig,
    stats: Arc<EngineStats>,
    sender: mpsc::Sender<Frame>,
    state: Arc<Mutex<EngineStateMachine>>,
    decoder: AsyncMutex<FrameDecoderStateMachine>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    send_timeout: Option<Duration>,
}

impl fmt::Debug for StreamEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamEngine")
            .field("config", &self.config)
            .field("status", &self.current_status())
            .field("send_timeout", &self.send_timeout)
            .finish()
    }
}

impl StreamEngine {
    pub fn try_new(
        config: EngineConfig,
    ) -> Result<(Self, mpsc::Receiver<Frame>, Arc<EngineStats>), EngineError> {
        config.validate()?;
        Ok(Self::from_validated_config(config))
    }

    pub fn new(config: EngineConfig) -> (Self, mpsc::Receiver<Frame>, Arc<EngineStats>) {
        Self::from_validated_config(config.sanitized())
    }

    fn from_validated_config(
        config: EngineConfig,
    ) -> (Self, mpsc::Receiver<Frame>, Arc<EngineStats>) {
        let (tx, rx) = mpsc::channel(config.worker_channels);
        let stats = Arc::new(EngineStats::default());
        let state = Arc::new(Mutex::new(EngineStateMachine::new()));
        let max_payload_size = config.buffer_capacity.saturating_sub(HEADER_SIZE);
        let decoder = AsyncMutex::new(FrameDecoderStateMachine::with_max_payload_size(
            max_payload_size,
        ));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let engine = Self {
            config,
            stats: Arc::clone(&stats),
            sender: tx,
            state,
            decoder,
            shutdown_tx,
            shutdown_rx,
            send_timeout: None,
        };
        (engine, rx, stats)
    }

    pub fn with_send_timeout(mut self, timeout: Duration) -> Self {
        self.send_timeout = Some(timeout);
        self
    }

    pub fn with_max_consecutive_errors(mut self, max_consecutive_errors: usize) -> Self {
        let max_payload = self.config.buffer_capacity.saturating_sub(HEADER_SIZE);
        *self.decoder.get_mut() = FrameDecoderStateMachine::with_max_payload_size(max_payload)
            .with_max_consecutive_errors(max_consecutive_errors);
        self
    }

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    pub fn create_ring_buffer(&self) -> RingBuffer {
        RingBuffer::new(self.config.buffer_capacity)
    }

    fn current_status(&self) -> EngineStatus {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .status()
    }

    fn transition_to_draining(&self) {
        let mut sm = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if sm.status() == EngineStatus::Ingesting {
            let _ = sm.transition(EngineStatus::Draining);
        }
    }

    pub async fn status(&self) -> EngineStatus {
        self.current_status()
    }

    pub async fn drain(&self) -> Result<(), EngineError> {
        let mut sm = self.state.lock().unwrap_or_else(|e| e.into_inner());
        sm.transition(EngineStatus::Draining)?;
        Ok(())
    }

    pub async fn ingest_chunk(
        &self,
        buffer: &mut RingBuffer,
        chunk: &[u8],
    ) -> Result<usize, &'static str> {
        match self.current_status() {
            EngineStatus::Stopped => return Err("Cannot ingest chunk: engine is stopped"),
            EngineStatus::Draining => return Err("Cannot ingest chunk: engine is draining"),
            EngineStatus::Ready | EngineStatus::Ingesting => {}
        }

        let mut shutdown_rx = self.shutdown_rx.clone();
        if *shutdown_rx.borrow() {
            return Err("Cannot ingest chunk: engine is stopped");
        }

        let mut decoder = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return Err("Cannot ingest chunk: engine is stopped");
                }
                self.decoder.lock().await
            }
            guard = self.decoder.lock() => guard,
        };

        {
            let mut sm = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match sm.status() {
                EngineStatus::Stopped => return Err("Cannot ingest chunk: engine is stopped"),
                EngineStatus::Draining => return Err("Cannot ingest chunk: engine is draining"),
                EngineStatus::Ingesting => {
                    return Err("Cannot ingest chunk: engine is already ingesting")
                }
                EngineStatus::Ready => {
                    if sm.transition(EngineStatus::Ingesting).is_err() {
                        return Err("Cannot ingest chunk: invalid engine state transition");
                    }
                }
            }
        }

        // Declared after `decoder` so `_ingest_guard` drops before releasing `decoder`.
        let _ingest_guard = IngestGuard::new(self.state.as_ref());

        let projected_len = buffer
            .len()
            .checked_add(chunk.len())
            .ok_or("Buffer overflow: length arithmetic overflow")?;
        if projected_len > self.config.buffer_capacity {
            return Err("Buffer overflow: chunk exceeds engine buffer capacity");
        }

        buffer.extend_from_slice(chunk)?;
        self.stats
            .bytes_processed
            .fetch_add(chunk.len() as u64, Ordering::Relaxed);

        let mut count = 0usize;

        loop {
            if *shutdown_rx.borrow() || self.current_status() != EngineStatus::Ingesting {
                break;
            }

            let prev_len = buffer.len();
            match decoder.decode_step(buffer) {
                Ok(Some(frame)) => {
                    if self.send_frame(frame, &mut shutdown_rx).await {
                        count = count.saturating_add(1);
                        self.stats.frames_processed.fetch_add(1, Ordering::Relaxed);
                    } else {
                        break;
                    }
                }
                Ok(None) => break,
                Err(ProtocolError::MaxResyncErrorsExceeded { .. }) => {
                    self.stats.decode_errors.fetch_add(1, Ordering::Relaxed);
                    warn!("Stream desynchronized: exceeded maximum consecutive decode errors");
                    return Err(
                        "Stream desynchronized: exceeded maximum consecutive decode errors",
                    );
                }
                Err(ProtocolError::InvalidStateTransition { .. }) => {
                    self.stats.decode_errors.fetch_add(1, Ordering::Relaxed);
                    decoder.reset();
                    warn!("Decoder FSM transition fault encountered; decoder reset");
                    return Err("Internal decoder state transition error");
                }
                Err(err) => {
                    self.stats.decode_errors.fetch_add(1, Ordering::Relaxed);
                    warn!(error = %err, "Recoverable protocol decode error");
                    // Defense-in-depth termination guarantee: error recovery must strictly shrink buffer.
                    if buffer.len() >= prev_len {
                        break;
                    }
                }
            }
        }

        Ok(count)
    }

    async fn send_frame(&self, frame: Frame, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
        if *shutdown_rx.borrow() {
            self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }

        let frame = match self.sender.try_send(frame) {
            Ok(()) => return true,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
                self.transition_to_draining();
                return false;
            }
            Err(mpsc::error::TrySendError::Full(unsent)) => unsent,
        };

        match self.send_timeout {
            Some(timeout) => {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => {
                        self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
                        false
                    }
                    res = tokio::time::timeout(timeout, self.sender.send(frame)) => {
                        match res {
                            Ok(Ok(())) => true,
                            Ok(Err(_)) => {
                                self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
                                self.transition_to_draining();
                                false
                            }
                            Err(_elapsed) => {
                                self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
                                warn!("Timed out sending frame to consumer channel");
                                false
                            }
                        }
                    }
                }
            }
            None => {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => {
                        self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
                        false
                    }
                    res = self.sender.send(frame) => {
                        if res.is_ok() {
                            true
                        } else {
                            self.stats.frames_dropped.fetch_add(1, Ordering::Relaxed);
                            self.transition_to_draining();
                            false
                        }
                    }
                }
            }
        }
    }

    pub async fn stop(&self) {
        {
            let mut sm = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let _ = sm.transition(EngineStatus::Stopped);
        }
        let _ = self.shutdown_tx.send(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ProtocolDecoder;

    #[test]
    fn engine_fsm_transition_table_is_strict() {
        let mut sm = EngineStateMachine::new();
        assert_eq!(sm.status(), EngineStatus::Ready);

        // Ready -> Ingesting -> Ready
        assert!(sm.transition(EngineStatus::Ingesting).is_ok());
        assert!(sm.transition(EngineStatus::Ingesting).is_err());
        assert!(sm.transition(EngineStatus::Ready).is_ok());

        // Ready -> Draining cannot return to Ready or Ingesting
        assert!(sm.transition(EngineStatus::Draining).is_ok());
        assert!(sm.transition(EngineStatus::Ready).is_err());
        assert!(sm.transition(EngineStatus::Ingesting).is_err());

        // Draining -> Stopped is terminal
        assert!(sm.transition(EngineStatus::Stopped).is_ok());
        assert!(sm.transition(EngineStatus::Ready).is_err());
        assert!(sm.transition(EngineStatus::Ingesting).is_err());
        assert!(sm.transition(EngineStatus::Draining).is_err());
        assert!(sm.transition(EngineStatus::Stopped).is_ok());
    }

    #[test]
    fn config_validation_and_safe_new_prevent_panics() {
        let zero_chan = EngineConfig {
            buffer_capacity: 1024,
            worker_channels: 0,
        };
        assert!(StreamEngine::try_new(zero_chan.clone()).is_err());

        // StreamEngine::new clamps invalid config instead of panicking in mpsc::channel(0)
        let (engine, _rx, _stats) = StreamEngine::new(zero_chan);
        assert_eq!(engine.config().worker_channels, 1);

        let tiny_buf = EngineConfig {
            buffer_capacity: 4,
            worker_channels: 8,
        };
        assert!(StreamEngine::try_new(tiny_buf).is_err());
    }

    #[tokio::test]
    async fn buffer_overflow_restores_ready_state() {
        let config = EngineConfig {
            buffer_capacity: 32,
            worker_channels: 16,
        };
        let (engine, _rx, _stats) = StreamEngine::try_new(config).unwrap();
        let mut ring = engine.create_ring_buffer();

        let oversized = vec![0u8; 64];
        assert!(engine.ingest_chunk(&mut ring, &oversized).await.is_err());
        assert_eq!(engine.status().await, EngineStatus::Ready);
    }

    #[tokio::test]
    async fn recovers_valid_frames_after_garbage_and_bad_crc() {
        let (engine, mut rx, stats) = StreamEngine::new(EngineConfig::default());
        let mut ring = engine.create_ring_buffer();

        let mut corrupt = ProtocolDecoder::encode(1, b"bad");
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xFF;
        let valid1 = ProtocolDecoder::encode(2, b"alpha");
        let valid2 = ProtocolDecoder::encode(3, b"beta");

        let mut chunk = vec![0xDE, 0xAD, 0xBE];
        chunk.extend_from_slice(&corrupt);
        chunk.extend_from_slice(&valid1);
        chunk.extend_from_slice(&valid2);

        let count = engine.ingest_chunk(&mut ring, &chunk).await.unwrap();
        assert_eq!(count, 2);
        assert_eq!(stats.frames_processed.load(Ordering::Relaxed), 2);
        assert!(stats.decode_errors.load(Ordering::Relaxed) >= 4);

        let f1 = rx.recv().await.unwrap();
        let f2 = rx.recv().await.unwrap();
        assert_eq!(f1.stream_id, 2);
        assert_eq!(&f1.payload[..], b"alpha");
        assert_eq!(f2.stream_id, 3);
        assert_eq!(&f2.payload[..], b"beta");
    }

    #[tokio::test]
    async fn closed_receiver_transitions_to_draining_and_blocks_further_ingest() {
        let (engine, rx, stats) = StreamEngine::new(EngineConfig::default());
        let mut ring = engine.create_ring_buffer();
        drop(rx);

        let wire = ProtocolDecoder::encode(1, b"payload");
        let delivered = engine.ingest_chunk(&mut ring, &wire).await.unwrap();
        assert_eq!(delivered, 0);
        assert_eq!(stats.frames_processed.load(Ordering::Relaxed), 0);
        assert_eq!(stats.frames_dropped.load(Ordering::Relaxed), 1);
        assert_eq!(engine.status().await, EngineStatus::Draining);

        // Subsequent ingestion is rejected while draining
        assert!(engine.ingest_chunk(&mut ring, &wire).await.is_err());

        engine.stop().await;
        assert_eq!(engine.status().await, EngineStatus::Stopped);
        assert!(engine.ingest_chunk(&mut ring, &wire).await.is_err());
    }

    #[tokio::test]
    async fn stop_unblocks_backpressured_ingest() {
        let config = EngineConfig {
            buffer_capacity: 1024,
            worker_channels: 1,
        };
        let (engine, _rx, stats) = StreamEngine::try_new(config).unwrap();
        let engine = Arc::new(engine);

        let mut wire = ProtocolDecoder::encode(1, b"one");
        wire.extend_from_slice(&ProtocolDecoder::encode(2, b"two"));

        let engine_ingest = Arc::clone(&engine);
        let handle = tokio::spawn(async move {
            let mut ring = engine_ingest.create_ring_buffer();
            engine_ingest.ingest_chunk(&mut ring, &wire).await
        });

        // Wait deterministically (bounded) until frame 1 fills the 1-slot channel
        for _ in 0..200 {
            if stats.frames_processed.load(Ordering::Relaxed) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        engine.stop().await;

        let delivered = tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("ingest should unblock on stop")
            .expect("task should not panic")
            .expect("ingest returns delivered count");
        assert_eq!(delivered, 1);
        assert_eq!(engine.status().await, EngineStatus::Stopped);
    }

    #[tokio::test]
    async fn max_consecutive_errors_prevents_garbage_flood() {
        let (engine, _rx, stats) = StreamEngine::new(EngineConfig::default());
        let engine = engine.with_max_consecutive_errors(4);
        let mut ring = engine.create_ring_buffer();

        let garbage = vec![0x00; 32];
        assert!(engine.ingest_chunk(&mut ring, &garbage).await.is_err());
        assert_eq!(stats.decode_errors.load(Ordering::Relaxed), 5);
        assert_eq!(engine.status().await, EngineStatus::Ready);
    }
}
