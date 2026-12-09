use std::fmt;
use std::mem::MaybeUninit;
use std::sync::atomic::{compiler_fence, Ordering};

use bytes::{Buf, BytesMut};

/// Hard upper bound on ring buffer capacity to prevent OOM DoS from untrusted sizes (256 MiB).
pub const MAX_RING_BUFFER_CAPACITY: usize = 256 * 1024 * 1024;

/// Maximum initial upfront allocation; buffers with larger configured capacities grow on demand
/// up to their bounded `capacity`.
const INITIAL_PREALLOC_CAPACITY: usize = 8 * 1024 * 1024;

#[inline(never)]
fn zeroize_bytes(buf: &mut [u8]) {
    for byte in buf.iter_mut() {
        // SAFETY: `byte` is a valid, aligned, exclusively borrowed writable `u8`.
        unsafe {
            std::ptr::write_volatile(byte as *mut u8, 0u8);
        }
    }
    compiler_fence(Ordering::SeqCst);
}

#[inline(never)]
fn zeroize_uninit(buf: &mut [MaybeUninit<u8>]) {
    for slot in buf.iter_mut() {
        // SAFETY: `slot.as_mut_ptr()` points to valid, aligned, writable spare memory.
        unsafe {
            std::ptr::write_volatile(slot.as_mut_ptr(), 0u8);
        }
    }
    compiler_fence(Ordering::SeqCst);
}

pub struct RingBuffer {
    storage: BytesMut,
    capacity: usize,
}

impl RingBuffer {
    pub fn new(capacity: usize) -> Self {
        let bounded_capacity = capacity.min(MAX_RING_BUFFER_CAPACITY);
        let initial_alloc = bounded_capacity.min(INITIAL_PREALLOC_CAPACITY);
        Self {
            storage: BytesMut::with_capacity(initial_alloc),
            capacity: bounded_capacity,
        }
    }

    pub fn try_new(capacity: usize) -> Result<Self, &'static str> {
        if capacity == 0 {
            return Err("RingBuffer capacity must be greater than 0");
        }
        if capacity > MAX_RING_BUFFER_CAPACITY {
            return Err("RingBuffer capacity exceeds MAX_RING_BUFFER_CAPACITY");
        }
        Ok(Self::new(capacity))
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn remaining_capacity(&self) -> usize {
        self.capacity.saturating_sub(self.storage.len())
    }

    pub fn extend_from_slice(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if chunk.is_empty() {
            return Ok(());
        }
        // Prevent memory fragmentation: reset logical window when drained
        if self.storage.is_empty() {
            self.storage.clear();
        }
        let new_len = self
            .storage
            .len()
            .checked_add(chunk.len())
            .ok_or("Buffer overflow: length arithmetic overflow")?;
        if new_len > self.capacity {
            return Err("Buffer overflow: chunk exceeds capacity");
        }
        self.storage.extend_from_slice(chunk);
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.storage.len()
    }

    pub fn is_empty(&self) -> bool {
        self.storage.is_empty()
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.storage[..]
    }

    pub fn advance(&mut self, cnt: usize) {
        let actual = cnt.min(self.storage.len());
        if actual == 0 {
            return;
        }
        zeroize_bytes(&mut self.storage[..actual]);
        self.storage.advance(actual);
        if self.storage.is_empty() {
            self.storage.clear();
        }
    }

    pub fn try_advance(&mut self, cnt: usize) -> Result<(), &'static str> {
        if cnt > self.storage.len() {
            return Err("Advance count exceeds buffered length");
        }
        self.advance(cnt);
        Ok(())
    }

    pub fn clear(&mut self) {
        if !self.storage.is_empty() {
            zeroize_bytes(&mut self.storage[..]);
        }
        self.storage.clear();
    }
}

impl Drop for RingBuffer {
    fn drop(&mut self) {
        if !self.storage.is_empty() {
            zeroize_bytes(&mut self.storage[..]);
        }
        self.storage.clear();
        zeroize_uninit(self.storage.spare_capacity_mut());
    }
}

impl fmt::Debug for RingBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RingBuffer")
            .field("len", &self.storage.len())
            .field("capacity", &self.capacity)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_new_validates_bounds() {
        assert!(RingBuffer::try_new(0).is_err());
        assert!(RingBuffer::try_new(MAX_RING_BUFFER_CAPACITY + 1).is_err());
        let buf = RingBuffer::try_new(64).expect("valid capacity");
        assert_eq!(buf.capacity(), 64);
        assert_eq!(buf.remaining_capacity(), 64);
        assert!(buf.is_empty());
    }

    #[test]
    fn new_clamps_excessive_capacity() {
        let buf = RingBuffer::new(usize::MAX);
        assert_eq!(buf.capacity(), MAX_RING_BUFFER_CAPACITY);
    }

    #[test]
    fn extend_and_advance_respect_bounds_without_panic() {
        let mut buf = RingBuffer::new(8);
        assert!(buf.extend_from_slice(&[]).is_ok());
        assert!(buf.extend_from_slice(&[1, 2, 3, 4]).is_ok());
        assert_eq!(buf.len(), 4);
        assert_eq!(buf.remaining_capacity(), 4);
        assert_eq!(buf.as_slice(), &[1, 2, 3, 4]);

        // Exceeding capacity fails cleanly without mutating existing contents
        assert!(buf.extend_from_slice(&[5, 6, 7, 8, 9]).is_err());
        assert_eq!(buf.as_slice(), &[1, 2, 3, 4]);

        // try_advance rejects out-of-bounds counts
        assert!(buf.try_advance(5).is_err());
        assert_eq!(buf.len(), 4);

        // advance clamps safely instead of panicking on out-of-bounds counts
        buf.advance(100);
        assert!(buf.is_empty());
        assert_eq!(buf.remaining_capacity(), 8);
    }

    #[test]
    fn debug_does_not_leak_payload_bytes() {
        let mut buf = RingBuffer::new(32);
        buf.extend_from_slice(b"super-secret-token").unwrap();
        let dbg = format!("{:?}", buf);
        assert!(!dbg.contains("super-secret-token"));
        assert!(dbg.contains("len"));
        assert!(dbg.contains("capacity"));
    }
}
