pub mod buffer;
pub mod engine;
pub mod protocol;

pub use buffer::{RingBuffer, MAX_RING_BUFFER_CAPACITY};
pub use engine::{
    EngineConfig, EngineError, EngineStateMachine, EngineStats, EngineStatus, StreamEngine,
    MAX_WORKER_CHANNELS, MIN_BUFFER_CAPACITY,
};
pub use protocol::{
    DecoderState, Frame, FrameDecoderStateMachine, ProtocolDecoder, ProtocolError,
    DEFAULT_MAX_CONSECUTIVE_ERRORS, DEFAULT_MAX_PAYLOAD_SIZE, HEADER_SIZE, MAGIC_BYTE,
};
