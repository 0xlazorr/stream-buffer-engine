use std::fmt;

use bytes::Bytes;
use crc32fast::Hasher;
use thiserror::Error;

use crate::buffer::RingBuffer;

pub const MAGIC_BYTE: u16 = 0xAA55;
pub const HEADER_SIZE: usize = 10;

/// Default maximum permitted payload length per frame (8 MiB minus header).
pub const DEFAULT_MAX_PAYLOAD_SIZE: usize = (1024 * 1024 * 8) - HEADER_SIZE;

/// Default maximum consecutive protocol errors tolerated before flagging stream desynchronization.
pub const DEFAULT_MAX_CONSECUTIVE_ERRORS: usize = 4096;

/// Upper bound on internal FSM transitions within a single `decode_step` call.
const MAX_DECODE_TRANSITIONS_PER_STEP: usize = 8;

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("Incomplete frame header: required {0} bytes")]
    IncompleteHeader(usize),
    #[error("Invalid magic byte prefix: expected 0xAA55, got {0:#06x}")]
    InvalidMagic(u16),
    #[error("Incomplete payload: expected {expected} bytes, available {available}")]
    IncompletePayload { expected: usize, available: usize },
    #[error("Checksum verification failed: expected {expected:#06x}, computed {computed:#06x}")]
    ChecksumMismatch { expected: u16, computed: u16 },
    #[error("Payload length {payload_len} exceeds configured maximum {max_payload_size}")]
    PayloadTooLarge {
        payload_len: usize,
        max_payload_size: usize,
    },
    #[error("Total frame length {frame_len} exceeds ring buffer capacity {buffer_capacity}")]
    FrameExceedsBuffer {
        frame_len: usize,
        buffer_capacity: usize,
    },
    #[error("Payload length {payload_len} caused arithmetic overflow")]
    LengthOverflow { payload_len: usize },
    #[error("Exceeded maximum consecutive decode errors ({limit})")]
    MaxResyncErrorsExceeded { limit: usize },
    #[error("Invalid decoder state transition: {from} -> {to}")]
    InvalidStateTransition {
        from: &'static str,
        to: &'static str,
    },
}

#[derive(Clone, PartialEq, Eq)]
pub struct Frame {
    pub stream_id: u16,
    pub payload: Bytes,
}

impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frame")
            .field("stream_id", &self.stream_id)
            .field("payload_len", &self.payload.len())
            .field("payload", &"<redacted>")
            .finish()
    }
}

/// Explicit Finite State Machine states for network stream protocol decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecoderState {
    AwaitingHeader {
        needed: usize,
    },
    ValidatingHeader {
        magic: u16,
    },
    AwaitingPayload {
        stream_id: u16,
        payload_len: usize,
        expected_checksum: u16,
        needed: usize,
    },
    VerifyingChecksum {
        stream_id: u16,
        payload_len: usize,
    },
    FrameComplete,
    ErrorRecovered,
}

impl DecoderState {
    pub fn name(&self) -> &'static str {
        match self {
            DecoderState::AwaitingHeader { .. } => "AwaitingHeader",
            DecoderState::ValidatingHeader { .. } => "ValidatingHeader",
            DecoderState::AwaitingPayload { .. } => "AwaitingPayload",
            DecoderState::VerifyingChecksum { .. } => "VerifyingChecksum",
            DecoderState::FrameComplete => "FrameComplete",
            DecoderState::ErrorRecovered => "ErrorRecovered",
        }
    }

    /// Exhaustive transition validator for [`DecoderState`].
    pub fn can_transition_to(&self, next: &DecoderState) -> bool {
        matches!(
            (self, next),
            (
                DecoderState::AwaitingHeader { .. },
                DecoderState::AwaitingHeader { .. }
            ) | (
                DecoderState::AwaitingHeader { .. },
                DecoderState::ValidatingHeader { .. }
            ) | (
                DecoderState::ValidatingHeader { .. },
                DecoderState::AwaitingPayload { .. }
            ) | (
                DecoderState::ValidatingHeader { .. },
                DecoderState::ErrorRecovered
            ) | (
                DecoderState::AwaitingPayload { .. },
                DecoderState::AwaitingPayload { .. }
            ) | (
                DecoderState::AwaitingPayload { .. },
                DecoderState::VerifyingChecksum { .. }
            ) | (
                DecoderState::AwaitingPayload { .. },
                DecoderState::AwaitingHeader { .. }
            ) | (
                DecoderState::VerifyingChecksum { .. },
                DecoderState::FrameComplete
            ) | (
                DecoderState::VerifyingChecksum { .. },
                DecoderState::ErrorRecovered
            ) | (
                DecoderState::FrameComplete,
                DecoderState::AwaitingHeader { .. }
            ) | (
                DecoderState::ErrorRecovered,
                DecoderState::AwaitingHeader { .. }
            )
        )
    }
}

fn parse_header(slice: &[u8]) -> Option<(u16, u16, u32, u16)> {
    let header_bytes = slice.get(..HEADER_SIZE)?;
    let header: &[u8; HEADER_SIZE] = header_bytes.try_into().ok()?;
    let magic = u16::from_be_bytes([header[0], header[1]]);
    let stream_id = u16::from_be_bytes([header[2], header[3]]);
    let payload_len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    let checksum = u16::from_be_bytes([header[8], header[9]]);
    Some((magic, stream_id, payload_len, checksum))
}

#[derive(Debug, Clone)]
pub struct FrameDecoderStateMachine {
    state: DecoderState,
    max_payload_size: usize,
    consecutive_errors: usize,
    max_consecutive_errors: usize,
}

impl Default for FrameDecoderStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameDecoderStateMachine {
    pub fn new() -> Self {
        Self::with_max_payload_size(DEFAULT_MAX_PAYLOAD_SIZE)
    }

    pub fn with_max_payload_size(max_payload_size: usize) -> Self {
        Self {
            state: DecoderState::AwaitingHeader {
                needed: HEADER_SIZE,
            },
            max_payload_size,
            consecutive_errors: 0,
            max_consecutive_errors: DEFAULT_MAX_CONSECUTIVE_ERRORS,
        }
    }

    pub fn with_max_consecutive_errors(mut self, max_consecutive_errors: usize) -> Self {
        self.max_consecutive_errors = max_consecutive_errors;
        self
    }

    pub fn state(&self) -> &DecoderState {
        &self.state
    }

    pub fn max_payload_size(&self) -> usize {
        self.max_payload_size
    }

    pub fn consecutive_errors(&self) -> usize {
        self.consecutive_errors
    }

    pub fn reset(&mut self) {
        self.state = DecoderState::AwaitingHeader {
            needed: HEADER_SIZE,
        };
        self.consecutive_errors = 0;
    }

    fn transition(&mut self, next: DecoderState) -> Result<(), ProtocolError> {
        if self.state.can_transition_to(&next) {
            self.state = next;
            Ok(())
        } else {
            Err(ProtocolError::InvalidStateTransition {
                from: self.state.name(),
                to: next.name(),
            })
        }
    }

    fn record_error(&mut self, err: ProtocolError) -> Result<Option<Frame>, ProtocolError> {
        if self.consecutive_errors >= self.max_consecutive_errors {
            return Err(ProtocolError::MaxResyncErrorsExceeded {
                limit: self.max_consecutive_errors,
            });
        }
        self.consecutive_errors += 1;
        Err(err)
    }

    pub fn decode_step(&mut self, buf: &mut RingBuffer) -> Result<Option<Frame>, ProtocolError> {
        for _ in 0..MAX_DECODE_TRANSITIONS_PER_STEP {
            match self.state.clone() {
                DecoderState::FrameComplete | DecoderState::ErrorRecovered => {
                    self.transition(DecoderState::AwaitingHeader {
                        needed: HEADER_SIZE,
                    })?;
                }
                DecoderState::AwaitingHeader { .. } => {
                    if buf.len() < HEADER_SIZE {
                        self.transition(DecoderState::AwaitingHeader {
                            needed: HEADER_SIZE - buf.len(),
                        })?;
                        return Ok(None);
                    }
                    let (magic, _, _, _) = match parse_header(buf.as_slice()) {
                        Some(parsed) => parsed,
                        None => {
                            self.transition(DecoderState::AwaitingHeader {
                                needed: HEADER_SIZE.saturating_sub(buf.len()),
                            })?;
                            return Ok(None);
                        }
                    };
                    self.transition(DecoderState::ValidatingHeader { magic })?;
                }
                DecoderState::ValidatingHeader { magic } => {
                    if magic != MAGIC_BYTE {
                        buf.advance(1);
                        self.transition(DecoderState::ErrorRecovered)?;
                        return self.record_error(ProtocolError::InvalidMagic(magic));
                    }

                    let (parsed_magic, stream_id, raw_payload_len, expected_checksum) =
                        match parse_header(buf.as_slice()) {
                            Some(parsed) => parsed,
                            None => {
                                self.transition(DecoderState::ErrorRecovered)?;
                                return self.record_error(ProtocolError::IncompleteHeader(
                                    HEADER_SIZE.saturating_sub(buf.len()),
                                ));
                            }
                        };

                    if parsed_magic != MAGIC_BYTE {
                        buf.advance(1);
                        self.transition(DecoderState::ErrorRecovered)?;
                        return self.record_error(ProtocolError::InvalidMagic(parsed_magic));
                    }

                    let payload_len = match usize::try_from(raw_payload_len) {
                        Ok(len) => len,
                        Err(_) => {
                            // Skip 2 bytes (0xAA 0x55); byte 1 is 0x55 so a real magic cannot start at offset 1
                            buf.advance(2);
                            self.transition(DecoderState::ErrorRecovered)?;
                            return self.record_error(ProtocolError::LengthOverflow {
                                payload_len: usize::MAX,
                            });
                        }
                    };

                    if payload_len > self.max_payload_size {
                        buf.advance(2);
                        self.transition(DecoderState::ErrorRecovered)?;
                        return self.record_error(ProtocolError::PayloadTooLarge {
                            payload_len,
                            max_payload_size: self.max_payload_size,
                        });
                    }

                    let total_frame_len = match HEADER_SIZE.checked_add(payload_len) {
                        Some(total) => total,
                        None => {
                            buf.advance(2);
                            self.transition(DecoderState::ErrorRecovered)?;
                            return self.record_error(ProtocolError::LengthOverflow {
                                payload_len,
                            });
                        }
                    };

                    if total_frame_len > buf.capacity() {
                        buf.advance(2);
                        self.transition(DecoderState::ErrorRecovered)?;
                        return self.record_error(ProtocolError::FrameExceedsBuffer {
                            frame_len: total_frame_len,
                            buffer_capacity: buf.capacity(),
                        });
                    }

                    let needed = total_frame_len.saturating_sub(buf.len());
                    self.transition(DecoderState::AwaitingPayload {
                        stream_id,
                        payload_len,
                        expected_checksum,
                        needed,
                    })?;
                }
                DecoderState::AwaitingPayload {
                    stream_id,
                    payload_len,
                    expected_checksum,
                    needed: _,
                } => {
                    let total_frame_len = match HEADER_SIZE.checked_add(payload_len) {
                        Some(total) => total,
                        None => {
                            self.transition(DecoderState::AwaitingHeader {
                                needed: HEADER_SIZE,
                            })?;
                            continue;
                        }
                    };

                    let header_consistent = match parse_header(buf.as_slice()) {
                        Some((magic, s_id, p_len, csum)) => {
                            magic == MAGIC_BYTE
                                && s_id == stream_id
                                && usize::try_from(p_len).ok() == Some(payload_len)
                                && csum == expected_checksum
                                && payload_len <= self.max_payload_size
                                && total_frame_len <= buf.capacity()
                        }
                        None => false,
                    };

                    if !header_consistent {
                        self.transition(DecoderState::AwaitingHeader {
                            needed: HEADER_SIZE,
                        })?;
                        continue;
                    }

                    if buf.len() < total_frame_len {
                        self.transition(DecoderState::AwaitingPayload {
                            stream_id,
                            payload_len,
                            expected_checksum,
                            needed: total_frame_len - buf.len(),
                        })?;
                        return Ok(None);
                    }

                    self.transition(DecoderState::VerifyingChecksum {
                        stream_id,
                        payload_len,
                    })?;
                }
                DecoderState::VerifyingChecksum {
                    stream_id,
                    payload_len,
                } => {
                    let total_frame_len = match HEADER_SIZE.checked_add(payload_len) {
                        Some(total) => total,
                        None => {
                            self.transition(DecoderState::ErrorRecovered)?;
                            return self.record_error(ProtocolError::LengthOverflow {
                                payload_len,
                            });
                        }
                    };

                    let expected_checksum = match parse_header(buf.as_slice()) {
                        Some((_, _, _, csum)) => csum,
                        None => {
                            self.transition(DecoderState::ErrorRecovered)?;
                            return self.record_error(ProtocolError::IncompleteHeader(
                                HEADER_SIZE.saturating_sub(buf.len()),
                            ));
                        }
                    };

                    let payload_slice = match buf.as_slice().get(HEADER_SIZE..total_frame_len) {
                        Some(slice) => slice,
                        None => {
                            self.transition(DecoderState::ErrorRecovered)?;
                            return self.record_error(ProtocolError::IncompletePayload {
                                expected: total_frame_len,
                                available: buf.len(),
                            });
                        }
                    };

                    let mut hasher = Hasher::new();
                    hasher.update(payload_slice);
                    let computed_checksum = (hasher.finalize() & 0xFFFF) as u16;

                    if computed_checksum != expected_checksum {
                        // Discard the entire invalid frame to prevent leaking corrupted payload into header parsing
                        buf.advance(total_frame_len);
                        self.transition(DecoderState::ErrorRecovered)?;
                        return self.record_error(ProtocolError::ChecksumMismatch {
                            expected: expected_checksum,
                            computed: computed_checksum,
                        });
                    }

                    let payload = Bytes::copy_from_slice(payload_slice);
                    buf.advance(total_frame_len);
                    self.consecutive_errors = 0;
                    self.transition(DecoderState::FrameComplete)?;

                    return Ok(Some(Frame { stream_id, payload }));
                }
            }
        }

        let current_name = self.state.name();
        self.reset();
        Err(ProtocolError::InvalidStateTransition {
            from: current_name,
            to: "AwaitingHeader",
        })
    }
}

pub struct ProtocolDecoder;

impl ProtocolDecoder {
    pub fn decode(buf: &mut RingBuffer) -> Result<Option<Frame>, ProtocolError> {
        let mut fsm = FrameDecoderStateMachine::new();
        fsm.decode_step(buf)
    }

    pub fn try_encode(stream_id: u16, payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
        Self::try_encode_with_limit(stream_id, payload, DEFAULT_MAX_PAYLOAD_SIZE)
    }

    pub fn try_encode_with_limit(
        stream_id: u16,
        payload: &[u8],
        max_payload_size: usize,
    ) -> Result<Vec<u8>, ProtocolError> {
        if payload.len() > max_payload_size {
            return Err(ProtocolError::PayloadTooLarge {
                payload_len: payload.len(),
                max_payload_size,
            });
        }
        let payload_len_u32 = u32::try_from(payload.len()).map_err(|_| {
            ProtocolError::LengthOverflow {
                payload_len: payload.len(),
            }
        })?;
        let total_len = HEADER_SIZE.checked_add(payload.len()).ok_or(
            ProtocolError::LengthOverflow {
                payload_len: payload.len(),
            },
        )?;

        let mut out = Vec::with_capacity(total_len);
        out.extend_from_slice(&MAGIC_BYTE.to_be_bytes());
        out.extend_from_slice(&stream_id.to_be_bytes());
        out.extend_from_slice(&payload_len_u32.to_be_bytes());

        let mut hasher = Hasher::new();
        hasher.update(payload);
        let checksum = (hasher.finalize() & 0xFFFF) as u16;
        out.extend_from_slice(&checksum.to_be_bytes());
        out.extend_from_slice(payload);
        Ok(out)
    }

    pub fn encode(stream_id: u16, payload: &[u8]) -> Vec<u8> {
        Self::try_encode_with_limit(stream_id, payload, u32::MAX as usize)
            .expect("payload length exceeds u32::MAX wire protocol limit")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_valid_and_empty_frames() {
        let mut buf = RingBuffer::new(1024);
        let mut fsm = FrameDecoderStateMachine::new();

        let empty_wire = ProtocolDecoder::encode(7, &[]);
        let data_wire = ProtocolDecoder::encode(42, b"hello stream");
        buf.extend_from_slice(&empty_wire).unwrap();
        buf.extend_from_slice(&data_wire).unwrap();

        let f1 = fsm.decode_step(&mut buf).unwrap().expect("empty frame");
        assert_eq!(f1.stream_id, 7);
        assert!(f1.payload.is_empty());
        assert_eq!(*fsm.state(), DecoderState::FrameComplete);

        let f2 = fsm.decode_step(&mut buf).unwrap().expect("data frame");
        assert_eq!(f2.stream_id, 42);
        assert_eq!(&f2.payload[..], b"hello stream");
        assert!(buf.is_empty());
    }

    #[test]
    fn handles_fragmented_header_and_payload() {
        let mut buf = RingBuffer::new(1024);
        let mut fsm = FrameDecoderStateMachine::new();
        let wire = ProtocolDecoder::encode(9, b"fragmented-payload");

        // Feed partial header
        buf.extend_from_slice(&wire[..5]).unwrap();
        assert_eq!(fsm.decode_step(&mut buf).unwrap(), None);
        assert_eq!(*fsm.state(), DecoderState::AwaitingHeader { needed: 5 });

        // Complete header + partial payload
        buf.extend_from_slice(&wire[5..14]).unwrap();
        assert_eq!(fsm.decode_step(&mut buf).unwrap(), None);
        match fsm.state() {
            DecoderState::AwaitingPayload {
                stream_id,
                payload_len,
                needed,
                ..
            } => {
                assert_eq!(*stream_id, 9);
                assert_eq!(*payload_len, b"fragmented-payload".len());
                assert_eq!(*needed, wire.len() - 14);
            }
            other => panic!("unexpected state: {:?}", other),
        }

        // Complete payload
        buf.extend_from_slice(&wire[14..]).unwrap();
        let frame = fsm.decode_step(&mut buf).unwrap().expect("decoded frame");
        assert_eq!(frame.stream_id, 9);
        assert_eq!(&frame.payload[..], b"fragmented-payload");
        assert_eq!(*fsm.state(), DecoderState::FrameComplete);
    }

    #[test]
    fn rejects_oversized_payload_length_without_deadlock() {
        let mut buf = RingBuffer::new(1024);
        let mut fsm = FrameDecoderStateMachine::with_max_payload_size(128);

        // Craft malicious header claiming u32::MAX payload length
        let mut malicious = Vec::new();
        malicious.extend_from_slice(&MAGIC_BYTE.to_be_bytes());
        malicious.extend_from_slice(&1u16.to_be_bytes());
        malicious.extend_from_slice(&u32::MAX.to_be_bytes());
        malicious.extend_from_slice(&0u16.to_be_bytes());

        let valid = ProtocolDecoder::encode(2, b"ok");
        buf.extend_from_slice(&malicious).unwrap();
        buf.extend_from_slice(&valid).unwrap();

        let err = fsm.decode_step(&mut buf).unwrap_err();
        assert!(matches!(err, ProtocolError::PayloadTooLarge { .. }));
        assert_eq!(*fsm.state(), DecoderState::ErrorRecovered);

        // Resynchronize past remaining malicious header bytes and recover the valid frame
        let mut recovered = None;
        for _ in 0..32 {
            match fsm.decode_step(&mut buf) {
                Ok(Some(frame)) => {
                    recovered = Some(frame);
                    break;
                }
                Ok(None) => break,
                Err(_) => continue,
            }
        }
        let frame = recovered.expect("should resynchronize to valid frame");
        assert_eq!(frame.stream_id, 2);
        assert_eq!(&frame.payload[..], b"ok");
    }

    #[test]
    fn rejects_frame_exceeding_ring_buffer_capacity() {
        let mut buf = RingBuffer::new(32);
        let mut fsm = FrameDecoderStateMachine::with_max_payload_size(1024);

        let mut header = Vec::new();
        header.extend_from_slice(&MAGIC_BYTE.to_be_bytes());
        header.extend_from_slice(&1u16.to_be_bytes());
        header.extend_from_slice(&64u32.to_be_bytes());
        header.extend_from_slice(&0u16.to_be_bytes());
        buf.extend_from_slice(&header).unwrap();

        let err = fsm.decode_step(&mut buf).unwrap_err();
        assert_eq!(
            err,
            ProtocolError::FrameExceedsBuffer {
                frame_len: HEADER_SIZE + 64,
                buffer_capacity: 32,
            }
        );
    }

    #[test]
    fn enforces_max_consecutive_errors_cap() {
        let mut buf = RingBuffer::new(128);
        buf.extend_from_slice(&[0x00; 20]).unwrap();
        let mut fsm = FrameDecoderStateMachine::new().with_max_consecutive_errors(3);

        assert!(matches!(
            fsm.decode_step(&mut buf),
            Err(ProtocolError::InvalidMagic(_))
        ));
        assert!(matches!(
            fsm.decode_step(&mut buf),
            Err(ProtocolError::InvalidMagic(_))
        ));
        assert!(matches!(
            fsm.decode_step(&mut buf),
            Err(ProtocolError::InvalidMagic(_))
        ));
        assert_eq!(
            fsm.decode_step(&mut buf),
            Err(ProtocolError::MaxResyncErrorsExceeded { limit: 3 })
        );
    }

    #[test]
    fn recovers_from_checksum_mismatch_and_external_buffer_clear() {
        let mut buf = RingBuffer::new(256);
        let mut fsm = FrameDecoderStateMachine::new();

        let mut bad = ProtocolDecoder::encode(1, b"corrupt");
        let last = bad.len() - 1;
        bad[last] ^= 0xFF;
        let good = ProtocolDecoder::encode(2, b"clean");

        buf.extend_from_slice(&bad).unwrap();
        buf.extend_from_slice(&good).unwrap();

        assert!(matches!(
            fsm.decode_step(&mut buf),
            Err(ProtocolError::ChecksumMismatch { .. })
        ));
        let frame = fsm.decode_step(&mut buf).unwrap().expect("clean frame");
        assert_eq!(frame.stream_id, 2);
        assert_eq!(&frame.payload[..], b"clean");

        // Enter AwaitingPayload then clear buffer externally
        let partial = ProtocolDecoder::encode(3, b"partial-frame-data");
        buf.extend_from_slice(&partial[..12]).unwrap();
        assert_eq!(fsm.decode_step(&mut buf).unwrap(), None);
        assert!(matches!(fsm.state(), DecoderState::AwaitingPayload { .. }));

        buf.clear();
        let replacement = ProtocolDecoder::encode(4, b"new");
        buf.extend_from_slice(&replacement).unwrap();
        let frame2 = fsm
            .decode_step(&mut buf)
            .unwrap()
            .expect("frame after clear");
        assert_eq!(frame2.stream_id, 4);
        assert_eq!(&frame2.payload[..], b"new");
    }

    #[test]
    fn frame_debug_redacts_payload() {
        let frame = Frame {
            stream_id: 5,
            payload: Bytes::from_static(b"top-secret-payload"),
        };
        let dbg = format!("{:?}", frame);
        assert!(!dbg.contains("top-secret-payload"));
        assert!(dbg.contains("<redacted>"));
        assert!(dbg.contains("payload_len"));
    }

    #[test]
    fn decoder_state_transition_table_rejects_invalid_jumps() {
        let awaiting_hdr = DecoderState::AwaitingHeader { needed: 10 };
        let frame_complete = DecoderState::FrameComplete;
        let verifying = DecoderState::VerifyingChecksum {
            stream_id: 1,
            payload_len: 4,
        };
        assert!(!awaiting_hdr.can_transition_to(&frame_complete));
        assert!(!awaiting_hdr.can_transition_to(&verifying));
        assert!(!frame_complete.can_transition_to(&verifying));
        assert!(frame_complete.can_transition_to(&awaiting_hdr));
    }
}
