//! Shared memory segment management for inter-process communication.
//!
//! This module provides high-level wrappers around POSIX shared memory
//! for creating and accessing shared ring buffers.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};

use shared_memory::{Shmem, ShmemConf, ShmemError};

use super::ring_buffer::{RingBufferError, RingBufferHeader, RingBufferReader, RingBufferWriter};
use crate::dcps::channels::mpsc::MpscSender;
use crate::std_runtime;
use crate::transport::interface::ShmReceiverConnector;
use crate::transport::types::{Locator, LOCATOR_KIND_SHMEM};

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

/// Extract segment name from an SHM locator.
pub fn segment_name_from_locator(locator: &Locator, domain_id: i32) -> Option<String> {
    if locator.kind() != LOCATOR_KIND_SHMEM {
        return None;
    }

    let host_id = locator.shmem_host_id();
    let participant_id = locator.port();

    Some(segment_name(domain_id, host_id, participant_id))
}

/// Receiver for reading from remote SHM segments.
///
/// Connects to publisher segments and reads data from them.
pub struct ShmSegmentReceiver {
    /// Remote segments we're connected to (publisher segments).
    /// Key is the segment name.
    remote_segments: Arc<Mutex<BTreeMap<String, RemoteShmSegment>>>,
}

impl ShmSegmentReceiver {
    /// Create a new SHM segment receiver.
    pub fn new() -> Self {
        Self {
            remote_segments: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Connect to a remote publisher's segment for receiving.
    pub fn connect_to_remote(&self, segment_name: &str) -> Result<(), ShmError> {
        let segment = RemoteShmSegment::open(segment_name)?;
        let mut remotes = self.remote_segments.lock().unwrap();
        remotes.insert(segment_name.to_string(), segment);
        Ok(())
    }

    /// Disconnect from a remote segment.
    pub fn disconnect_from_remote(&self, segment_name: &str) {
        let mut remotes = self.remote_segments.lock().unwrap();
        remotes.remove(segment_name);
    }

    /// Check if we're connected to a remote segment.
    pub fn is_connected(&self, segment_name: &str) -> bool {
        let remotes = self.remote_segments.lock().unwrap();
        remotes.contains_key(segment_name)
    }
}

impl Default for ShmSegmentReceiver {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for ShmSegmentReceiver {
    fn clone(&self) -> Self {
        Self {
            remote_segments: Arc::clone(&self.remote_segments),
        }
    }
}

impl ShmReceiverConnector for ShmSegmentReceiver {
    fn connect_to_segment(&self, segment_name: &str) -> Result<(), String> {
        self.connect_to_remote(segment_name)
            .map_err(|e| format!("{:?}", e))
    }

    fn disconnect_from_segment(&self, segment_name: &str) {
        self.disconnect_from_remote(segment_name);
    }

    fn is_connected(&self, segment_name: &str) -> bool {
        ShmSegmentReceiver::is_connected(self, segment_name)
    }
}

/// Receiver loop that polls remote segments for data.
/// Exits when the sender channel is closed.
pub fn shm_receiver_loop(
    receiver: ShmSegmentReceiver,
    sender: MpscSender<Arc<[u8]>>,
) {
    const POLL_INTERVAL: Duration = Duration::from_millis(1);

    loop {
        let mut messages = Vec::new();
        let mut dead_segments = Vec::new();

        {
            let mut remotes = receiver.remote_segments.lock().unwrap();

            for (name, segment) in remotes.iter() {
                // Check if owner (publisher) is still alive
                if !segment.is_owner_alive() {
                    dead_segments.push(name.clone());
                    continue;
                }

                // Create a reader for this poll
                if let Ok(reader) = segment.reader() {
                    // Read all available messages
                    while let Ok(data) = reader.try_read() {
                        messages.push(data);
                    }
                    // Reader drops here, unregistering
                }
            }

            // Remove dead segments (publisher died)
            for name in dead_segments {
                remotes.remove(&name);
            }
        }

        // Send all received messages to the DDS layer
        for data in messages {
            let arc_data: Arc<[u8]> = Arc::from(data.into_boxed_slice());
            if std_runtime::executor::block_on(sender.send(arc_data)).is_err() {
                return; // Channel closed, exit
            }
        }

        // Sleep a bit before next poll
        // TODO: Use futex wait on the notify field for better latency
        thread::sleep(POLL_INTERVAL);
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

    #[test]
    fn test_segment_name_from_locator() {
        let host_id = [0x12, 0x34, 0x56, 0x78];
        let participant_id = 42;
        let domain_id = 0;

        let name = segment_name(domain_id, host_id, participant_id);
        let hash = segment_name_hash(&name);

        let locator = Locator::new_shmem(participant_id, host_id, hash);
        let recovered_name = segment_name_from_locator(&locator, domain_id);

        assert_eq!(recovered_name, Some(name));
    }

    // Note: Cross-process tests require separate test binaries
}
