//! Shared memory segment management for inter-process communication.
//!
//! This module provides high-level wrappers around POSIX shared memory
//! for creating and accessing shared ring buffers.

use alloc::string::String;
use alloc::sync::Arc;
use core::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use shared_memory::{Shmem, ShmemConf, ShmemError};

use super::ring_buffer::{RingBufferError, RingBufferHeader, RingBufferReader, RingBufferWriter};

/// Default number of slots in the ring buffer.
pub const DEFAULT_CAPACITY: u32 = 256;

/// Default maximum message size per slot (64 KB).
pub const DEFAULT_SLOT_SIZE: u32 = 64 * 1024;

/// Heartbeat interval in milliseconds.
pub const HEARTBEAT_INTERVAL_MS: u64 = 100;

/// Heartbeat timeout for detecting dead owners (500 ms).
pub const HEARTBEAT_TIMEOUT_MS: u64 = 500;

/// Error types for shared memory operations.
#[derive(Debug)]
pub enum ShmError {
    /// Failed to create shared memory segment.
    CreateFailed(String),
    /// Failed to open existing segment.
    OpenFailed(String),
    /// Segment owner is dead.
    OwnerDead,
    /// Ring buffer error.
    RingBuffer(RingBufferError),
    /// Segment name is invalid.
    InvalidName,
}

impl From<ShmemError> for ShmError {
    fn from(e: ShmemError) -> Self {
        ShmError::CreateFailed(format!("{:?}", e))
    }
}

impl From<RingBufferError> for ShmError {
    fn from(e: RingBufferError) -> Self {
        ShmError::RingBuffer(e)
    }
}

/// Generate a shared memory segment name for a participant.
pub fn segment_name(domain_id: i32, host_id: [u8; 4], participant_id: u32) -> String {
    alloc::format!(
        "dust_dds_{}_{:02x}{:02x}{:02x}{:02x}_{}",
        domain_id,
        host_id[0],
        host_id[1],
        host_id[2],
        host_id[3],
        participant_id
    )
}

/// Compute a hash of the segment name for use in locators.
pub fn segment_name_hash(name: &str) -> [u8; 8] {
    // Simple hash using FNV-1a
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in name.bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash.to_le_bytes()
}

/// A shared memory segment owned by this process.
///
/// When dropped, the segment is unlinked (deleted).
pub struct OwnedShmSegment {
    shmem: Shmem,
    name: String,
    size: usize,
    shutdown: Arc<AtomicBool>,
    heartbeat_thread: Option<JoinHandle<()>>,
}

// SAFETY: The Shmem pointer is only accessed through atomic operations
// and the ring buffer synchronization primitives.
unsafe impl Send for OwnedShmSegment {}
unsafe impl Sync for OwnedShmSegment {}

impl OwnedShmSegment {
    /// Create a new shared memory segment.
    pub fn create(
        name: &str,
        capacity: u32,
        slot_size: u32,
    ) -> Result<Self, ShmError> {
        let size = RingBufferWriter::required_size(capacity, slot_size);

        // Create the shared memory segment
        let shmem = ShmemConf::new()
            .size(size)
            .os_id(name)
            .create()
            .map_err(|e| ShmError::CreateFailed(format!("{}: {:?}", name, e)))?;

        // Initialize the ring buffer
        unsafe {
            RingBufferWriter::init(shmem.as_ptr() as *mut u8, size, capacity, slot_size)?;
        }

        let shutdown = Arc::new(AtomicBool::new(false));

        // Start heartbeat thread
        let heartbeat_thread = {
            let shutdown = Arc::clone(&shutdown);
            let ptr = shmem.as_ptr() as usize; // Convert to usize for Send
            let size = size;

            Some(thread::spawn(move || {
                while !shutdown.load(Ordering::Relaxed) {
                    // Update heartbeat
                    let writer = unsafe {
                        RingBufferWriter::new(ptr as *mut u8, size)
                    };
                    if let Ok(w) = writer {
                        w.header().update_heartbeat();
                    }
                    thread::sleep(Duration::from_millis(HEARTBEAT_INTERVAL_MS));
                }
            }))
        };

        Ok(Self {
            shmem,
            name: name.into(),
            size,
            shutdown,
            heartbeat_thread,
        })
    }

    /// Get the segment name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get the segment size.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Get a writer for this segment.
    pub fn writer(&self) -> Result<RingBufferWriter, RingBufferError> {
        unsafe { RingBufferWriter::new(self.shmem.as_ptr() as *mut u8, self.size) }
    }

    /// Get the raw pointer to the shared memory.
    pub fn as_ptr(&self) -> *mut u8 {
        self.shmem.as_ptr() as *mut u8
    }
}

impl Drop for OwnedShmSegment {
    fn drop(&mut self) {
        // Signal heartbeat thread to stop
        self.shutdown.store(true, Ordering::Relaxed);

        // Wait for heartbeat thread
        if let Some(handle) = self.heartbeat_thread.take() {
            let _ = handle.join();
        }

        // Shmem will be dropped automatically, unlinking the segment
    }
}

/// A shared memory segment opened for reading (owned by another process).
pub struct RemoteShmSegment {
    shmem: Shmem,
    name: String,
    size: usize,
}

// SAFETY: The Shmem pointer is only accessed through atomic operations
// and the ring buffer synchronization primitives.
unsafe impl Send for RemoteShmSegment {}
unsafe impl Sync for RemoteShmSegment {}

impl RemoteShmSegment {
    /// Open an existing shared memory segment.
    pub fn open(name: &str) -> Result<Self, ShmError> {
        let shmem = ShmemConf::new()
            .os_id(name)
            .open()
            .map_err(|e| ShmError::OpenFailed(format!("{}: {:?}", name, e)))?;

        let size = shmem.len();

        // Verify the segment is valid and owner is alive by checking header directly
        // (without registering as a reader)
        if size < core::mem::size_of::<RingBufferHeader>() {
            return Err(ShmError::OpenFailed("Segment too small".into()));
        }

        let header = unsafe { &*(shmem.as_ptr() as *const RingBufferHeader) };

        if !header.is_valid() {
            return Err(ShmError::OpenFailed("Invalid ring buffer header".into()));
        }

        if !header.is_owner_alive(HEARTBEAT_TIMEOUT_MS) {
            return Err(ShmError::OwnerDead);
        }

        Ok(Self {
            shmem,
            name: name.into(),
            size,
        })
    }

    /// Get the segment name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get the segment size.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Create a reader for this segment.
    pub fn reader(&self) -> Result<RingBufferReader, RingBufferError> {
        unsafe { RingBufferReader::new(self.shmem.as_ptr(), self.size) }
    }

    /// Check if the segment owner is still alive.
    pub fn is_owner_alive(&self) -> bool {
        let header = unsafe { &*(self.shmem.as_ptr() as *const RingBufferHeader) };
        header.is_owner_alive(HEARTBEAT_TIMEOUT_MS)
    }

    /// Get the raw pointer to the shared memory.
    pub fn as_ptr(&self) -> *const u8 {
        self.shmem.as_ptr()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_segment_name() {
        let name = segment_name(0, [0x12, 0x34, 0x56, 0x78], 42);
        assert_eq!(name, "dust_dds_0_12345678_42");
    }

    #[test]
    fn test_segment_name_hash() {
        let name = "dust_dds_0_12345678_42";
        let hash = segment_name_hash(name);
        // Hash should be deterministic
        assert_eq!(hash, segment_name_hash(name));
    }

    #[test]
    fn test_create_and_write() {
        let name = format!("test_shm_{}", std::process::id());
        let segment = OwnedShmSegment::create(&name, 16, 256).expect("Failed to create segment");

        let writer = segment.writer().expect("Failed to get writer");
        writer.try_write(b"Hello, SHM!").expect("Write failed");
    }

    // Note: Cross-process tests require separate test binaries
}
