//! Lock-free ring buffer for shared memory message passing.
//!
//! This ring buffer supports single-producer, multiple-consumer (SPMC) semantics.
//! Each reader maintains its own cursor, allowing independent progress.
//! Slots are only reused when ALL readers have consumed them.

#![allow(unsafe_op_in_unsafe_fn)]

use core::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};

use super::sync::ShmNotify;
use crate::transport::types::ReliabilityKind;

/// Magic number to identify a valid ring buffer header.
pub const RING_BUFFER_MAGIC: u32 = 0x44445348; // "DDSH" in little-endian

/// Current version of the ring buffer format.
pub const RING_BUFFER_VERSION: u32 = 1;

/// Maximum number of concurrent readers.
pub const MAX_READERS: usize = 64;

/// Special value indicating an unregistered reader slot.
pub const READER_SLOT_EMPTY: u64 = u64::MAX;

/// Reader flags for per-reader metadata.
pub mod reader_flags {
    /// Reader is registered and active.
    pub const ACTIVE: u8 = 0x01;
    /// Reader uses RELIABLE QoS (blocks writer if slow).
    pub const RELIABLE: u8 = 0x02;
    /// Reader uses BEST_EFFORT QoS (can skip messages).
    pub const BEST_EFFORT: u8 = 0x00;
}

/// Header for the shared memory ring buffer.
///
/// This structure is placed at the beginning of the shared memory segment.
/// All fields are designed for atomic access from multiple processes.
#[repr(C, align(64))]
pub struct RingBufferHeader {
    /// Magic number to identify valid buffer (RING_BUFFER_MAGIC).
    pub magic: AtomicU32,
    /// Version of the ring buffer format.
    pub version: AtomicU32,
    /// PID of the process that created this buffer.
    pub owner_pid: AtomicU32,
    /// Number of slots in the ring buffer.
    pub capacity: AtomicU32,
    /// Maximum size of data in each slot (excluding header).
    pub slot_size: AtomicU32,
    /// Number of currently registered readers.
    pub num_readers: AtomicU32,
    /// Write sequence number (monotonically increasing).
    /// This is the sequence number of the NEXT slot to be written.
    pub write_seq: AtomicU64,
    /// Last heartbeat timestamp (milliseconds since epoch).
    pub heartbeat: AtomicU64,
    /// Notification for readers when data is available.
    pub notify: ShmNotify,
    /// Per-reader flags (reliability, active status).
    /// See `reader_flags` module for flag definitions.
    pub reader_flags: [AtomicU8; MAX_READERS],
    /// Per-reader cursor positions (sequence number of next message to read).
    /// READER_SLOT_EMPTY indicates an unregistered slot.
    pub reader_cursors: [AtomicU64; MAX_READERS],
}

impl RingBufferHeader {
    /// Initialize a new ring buffer header.
    pub fn init(&self, owner_pid: u32, capacity: u32, slot_size: u32) {
        self.magic.store(RING_BUFFER_MAGIC, Ordering::Release);
        self.version.store(RING_BUFFER_VERSION, Ordering::Release);
        self.owner_pid.store(owner_pid, Ordering::Release);
        self.capacity.store(capacity, Ordering::Release);
        self.slot_size.store(slot_size, Ordering::Release);
        self.num_readers.store(0, Ordering::Release);
        self.write_seq.store(0, Ordering::Release);
        self.heartbeat.store(0, Ordering::Release);

        // Mark all reader slots as empty
        for cursor in &self.reader_cursors {
            cursor.store(READER_SLOT_EMPTY, Ordering::Release);
        }
        for flags in &self.reader_flags {
            flags.store(0, Ordering::Release);
        }
    }

    /// Check if the header is valid.
    pub fn is_valid(&self) -> bool {
        self.magic.load(Ordering::Acquire) == RING_BUFFER_MAGIC
            && self.version.load(Ordering::Acquire) == RING_BUFFER_VERSION
    }

    /// Update the heartbeat timestamp to current time.
    pub fn update_heartbeat(&self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.heartbeat.store(now, Ordering::Release);
    }

    /// Check if the owner is alive based on heartbeat.
    pub fn is_owner_alive(&self, timeout_ms: u64) -> bool {
        let last = self.heartbeat.load(Ordering::Acquire);
        if last == 0 {
            return true; // Not yet initialized
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        now.saturating_sub(last) < timeout_ms
    }

    /// Find the minimum cursor among RELIABLE readers (slowest reliable reader).
    /// Only reliable readers block the writer.
    /// Returns None if there are no reliable readers.
    pub fn min_reliable_reader_cursor(&self) -> Option<u64> {
        let mut min = None;
        for (id, cursor) in self.reader_cursors.iter().enumerate() {
            let val = cursor.load(Ordering::Acquire);
            if val != READER_SLOT_EMPTY {
                // Only consider RELIABLE readers for blocking
                let flags = self.reader_flags[id].load(Ordering::Acquire);
                if flags & reader_flags::RELIABLE != 0 {
                    min = Some(min.map_or(val, |m: u64| m.min(val)));
                }
            }
        }
        min
    }

    /// Find the minimum cursor among ALL readers (for diagnostics).
    /// Returns None if there are no readers.
    pub fn min_reader_cursor(&self) -> Option<u64> {
        let mut min = None;
        for cursor in &self.reader_cursors {
            let val = cursor.load(Ordering::Acquire);
            if val != READER_SLOT_EMPTY {
                min = Some(min.map_or(val, |m: u64| m.min(val)));
            }
        }
        min
    }

    /// Register a new reader and return its reader ID.
    ///
    /// # Arguments
    /// * `start_seq` - The sequence number to start reading from
    /// * `reliability` - The reliability QoS for this reader
    ///
    /// Returns None if no slots are available.
    pub fn register_reader(&self, start_seq: u64, reliability: ReliabilityKind) -> Option<usize> {
        for (id, cursor) in self.reader_cursors.iter().enumerate() {
            // Try to claim this slot
            if cursor
                .compare_exchange(
                    READER_SLOT_EMPTY,
                    start_seq,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                // Set reader flags based on reliability
                let flags = reader_flags::ACTIVE
                    | match reliability {
                        ReliabilityKind::Reliable => reader_flags::RELIABLE,
                        ReliabilityKind::BestEffort => reader_flags::BEST_EFFORT,
                    };
                self.reader_flags[id].store(flags, Ordering::Release);
                self.num_readers.fetch_add(1, Ordering::AcqRel);
                return Some(id);
            }
        }
        None
    }

    /// Unregister a reader.
    pub fn unregister_reader(&self, reader_id: usize) {
        if reader_id < MAX_READERS {
            let old = self.reader_cursors[reader_id].swap(READER_SLOT_EMPTY, Ordering::AcqRel);
            if old != READER_SLOT_EMPTY {
                self.reader_flags[reader_id].store(0, Ordering::Release);
                self.num_readers.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    /// Get the reliability kind for a reader.
    pub fn reader_reliability(&self, reader_id: usize) -> Option<ReliabilityKind> {
        if reader_id >= MAX_READERS {
            return None;
        }
        let flags = self.reader_flags[reader_id].load(Ordering::Acquire);
        if flags & reader_flags::ACTIVE == 0 {
            return None;
        }
        if flags & reader_flags::RELIABLE != 0 {
            Some(ReliabilityKind::Reliable)
        } else {
            Some(ReliabilityKind::BestEffort)
        }
    }
}

/// Header for each slot in the ring buffer.
#[repr(C, align(8))]
pub struct SlotHeader {
    /// Sequence number of the message in this slot.
    /// Readers use this to determine if the slot contains their next message.
    pub sequence: AtomicU64,
    /// Length of data in this slot.
    pub length: AtomicU32,
    /// Padding for alignment.
    _pad: AtomicU32,
}

impl SlotHeader {
    /// Initialize an empty slot with sequence 0.
    pub fn init(&self) {
        self.sequence.store(0, Ordering::Release);
        self.length.store(0, Ordering::Release);
    }
}

/// Error types for ring buffer operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingBufferError {
    /// The ring buffer is full (slowest reader hasn't caught up).
    BufferFull,
    /// No data available for this reader.
    NoData,
    /// The data is too large for a single slot.
    DataTooLarge,
    /// The ring buffer is corrupted or invalid.
    InvalidBuffer,
    /// No reader slots available.
    TooManyReaders,
    /// Invalid reader ID.
    InvalidReaderId,
    /// Reader has fallen behind and missed messages (buffer wrapped).
    ReaderOverrun,
}

/// A view into a ring buffer in shared memory (writer side).
///
/// This struct provides write access to a ring buffer that exists in shared memory.
pub struct RingBufferWriter {
    header: *const RingBufferHeader,
    /// Raw pointer to the slot base. (raw pointer because memory allocation for
    /// shared memory is done by clib)
    slots_base: *mut u8,
    /// Slot_stride = size_of(SlotHeader) + slot_size
    slot_stride: usize,
    /// Number of slots
    capacity: u64,
}

// SAFETY: RingBufferWriter uses atomics for all shared state.
unsafe impl Send for RingBufferWriter {}
unsafe impl Sync for RingBufferWriter {}

impl RingBufferWriter {
    /// Create a new writer view into a ring buffer.
    ///
    /// # Safety
    ///
    /// The caller must ensure that:
    /// - `base` points to valid, properly aligned memory for a RingBufferHeader
    /// - The memory region is large enough for the header plus all slots
    /// - The memory remains valid for the lifetime of this view
    pub unsafe fn new(base: *mut u8, total_size: usize) -> Result<Self, RingBufferError> {
        if total_size < core::mem::size_of::<RingBufferHeader>() {
            return Err(RingBufferError::InvalidBuffer);
        }

        let header = base as *const RingBufferHeader;

        if !(*header).is_valid() {
            return Err(RingBufferError::InvalidBuffer);
        }

        let capacity = (*header).capacity.load(Ordering::Acquire) as usize;
        let slot_size = (*header).slot_size.load(Ordering::Acquire) as usize;
        let slot_stride = core::mem::size_of::<SlotHeader>() + slot_size;

        let slots_base = base.add(core::mem::size_of::<RingBufferHeader>());

        let required_size = core::mem::size_of::<RingBufferHeader>() + capacity * slot_stride;
        if total_size < required_size {
            return Err(RingBufferError::InvalidBuffer);
        }

        Ok(Self {
            header,
            slots_base,
            slot_stride,
            capacity: capacity as u64,
        })
    }

    /// Initialize a new ring buffer in the given memory region.
    ///
    /// # Safety
    ///
    /// The caller must ensure that:
    /// - `base` points to valid, writable, properly aligned memory
    /// - The memory region is large enough for the header plus all slots
    /// - No other process is currently using this memory
    pub unsafe fn init(
        base: *mut u8,
        total_size: usize,
        capacity: u32,
        slot_size: u32,
    ) -> Result<Self, RingBufferError> {
        let slot_stride = core::mem::size_of::<SlotHeader>() + slot_size as usize;
        let required_size =
            core::mem::size_of::<RingBufferHeader>() + (capacity as usize) * slot_stride;

        if total_size < required_size {
            return Err(RingBufferError::InvalidBuffer);
        }

        // Initialize header
        let header = base as *mut RingBufferHeader;
        let owner_pid = std::process::id();
        (*header).init(owner_pid, capacity, slot_size);

        // Initialize all slots
        let slots_base = base.add(core::mem::size_of::<RingBufferHeader>());
        for i in 0..capacity as usize {
            let slot = slots_base.add(i * slot_stride) as *mut SlotHeader;
            (*slot).init();
        }

        Ok(Self {
            header,
            slots_base,
            slot_stride,
            capacity: capacity as u64,
        })
    }

    /// Get a reference to the header.
    pub fn header(&self) -> &RingBufferHeader {
        unsafe { &*self.header }
    }

    /// Get the slot header at the given index.
    fn slot_header(&self, index: usize) -> &SlotHeader {
        unsafe {
            let ptr = self.slots_base.add(index * self.slot_stride) as *const SlotHeader;
            &*ptr
        }
    }

    /// Get a mutable pointer to the data portion of a slot.
    fn slot_data_ptr(&self, index: usize) -> *mut u8 {
        unsafe {
            self.slots_base
                .add(index * self.slot_stride)
                .add(core::mem::size_of::<SlotHeader>())
        }
    }

    /// Try to write data to the ring buffer.
    ///
    /// Returns `Ok(sequence_number)` if the data was written successfully,
    /// or an error if the buffer is full or the data is too large.
    ///
    /// Note: Only RELIABLE readers block the writer. BEST_EFFORT readers
    /// may be overrun and will need to skip ahead to recover.
    pub fn try_write(&self, data: &[u8]) -> Result<u64, RingBufferError> {
        let header = self.header();
        let slot_size = header.slot_size.load(Ordering::Acquire) as usize;

        if data.len() > slot_size {
            return Err(RingBufferError::DataTooLarge);
        }

        let write_seq = header.write_seq.load(Ordering::Acquire);
        let slot_index = (write_seq % self.capacity) as usize;

        // Check if we can write to this slot
        // Only RELIABLE readers block the writer - BEST_EFFORT readers can be overrun
        // Example with capacity = 4:
        // Sequences:    0   1   2   3   4   5   6   7   8   9
        // Slot index:   0   1   2   3   0   1   2   3   0   1
        //                               ↑               ↑
        //                          min_cursor=4    write_seq=8
        //
        if let Some(min_cursor) = header.min_reliable_reader_cursor() {
            if write_seq >= min_cursor + self.capacity {
                return Err(RingBufferError::BufferFull);
            }
        }
        // If no reliable readers, we can always write (best-effort readers may be overrun)

        let slot = self.slot_header(slot_index);

        // Write the data
        unsafe {
            let data_ptr = self.slot_data_ptr(slot_index);
            core::ptr::copy_nonoverlapping(data.as_ptr(), data_ptr, data.len());
        }

        // Update slot header (length first, then sequence to make it visible)
        slot.length.store(data.len() as u32, Ordering::Release);
        slot.sequence.store(write_seq + 1, Ordering::Release); // +1 so readers see seq > their cursor

        // Why +1? It distinguishes "empty/stale" from "written":
        //   ┌───────────────┬────────────────────────────┐
        //   │ slot.sequence │          Meaning           │
        //   ├───────────────┼────────────────────────────┤
        //   │ 0             │ Never written (fresh slot) │
        //   ├───────────────┼────────────────────────────┤
        //   │ N+1           │ Contains message N         │
        //   └───────────────┴────────────────────────────┘
        // Without +1, sequence 0 would be ambiguous—is it "empty" or "contains message 0"?

        // Advance write sequence
        header.write_seq.store(write_seq + 1, Ordering::Release);

        // Notify readers
        header.notify.notify_all();

        Ok(write_seq)
    }

    /// Calculate the required size for a ring buffer with given parameters.
    pub fn required_size(capacity: u32, slot_size: u32) -> usize {
        let slot_stride = core::mem::size_of::<SlotHeader>() + slot_size as usize;
        core::mem::size_of::<RingBufferHeader>() + (capacity as usize) * slot_stride
    }
}

/// A view into a ring buffer in shared memory (reader side).
///
/// Each reader maintains its own cursor position. The reliability QoS
/// determines how the reader handles falling behind:
/// - RELIABLE readers block the writer if they're slow
/// - BEST_EFFORT readers may be overrun and need to skip ahead
pub struct RingBufferReader {
    header: *const RingBufferHeader,
    slots_base: *const u8,
    slot_stride: usize,
    capacity: u64,
    reader_id: usize,
    reliability: ReliabilityKind,
}

// SAFETY: RingBufferReader uses atomics for all shared state.
unsafe impl Send for RingBufferReader {}
unsafe impl Sync for RingBufferReader {}

impl RingBufferReader {
    /// Create a new reader view into a ring buffer with BEST_EFFORT reliability.
    ///
    /// The reader will start receiving messages from the current write position
    /// (i.e., only new messages, not historical ones).
    ///
    /// # Safety
    ///
    /// The caller must ensure that:
    /// - `base` points to valid, properly aligned memory for a RingBufferHeader
    /// - The memory region is large enough for the header plus all slots
    /// - The memory remains valid for the lifetime of this view
    pub unsafe fn new(base: *const u8, total_size: usize) -> Result<Self, RingBufferError> {
        Self::new_with_reliability(base, total_size, ReliabilityKind::BestEffort, None)
    }

    /// Create a new reader view with specified reliability QoS.
    ///
    /// # Arguments
    /// * `base` - Pointer to the shared memory region
    /// * `total_size` - Size of the shared memory region
    /// * `reliability` - The reliability QoS for this reader:
    ///   - `Reliable`: This reader blocks the writer if it falls behind
    ///   - `BestEffort`: This reader may be overrun and needs to skip ahead
    /// * `start_seq` - Starting sequence number, or `None` to start from current write position
    ///
    /// # Safety
    ///
    /// Same requirements as `new`.
    pub unsafe fn new_with_reliability(
        base: *const u8,
        total_size: usize,
        reliability: ReliabilityKind,
        start_seq: Option<u64>,
    ) -> Result<Self, RingBufferError> {
        if total_size < core::mem::size_of::<RingBufferHeader>() {
            return Err(RingBufferError::InvalidBuffer);
        }

        let header = base as *const RingBufferHeader;

        if !(*header).is_valid() {
            return Err(RingBufferError::InvalidBuffer);
        }

        let capacity = (*header).capacity.load(Ordering::Acquire) as usize;
        let slot_size = (*header).slot_size.load(Ordering::Acquire) as usize;
        let slot_stride = core::mem::size_of::<SlotHeader>() + slot_size;

        let slots_base = base.add(core::mem::size_of::<RingBufferHeader>());

        let required_size = core::mem::size_of::<RingBufferHeader>() + capacity * slot_stride;
        if total_size < required_size {
            return Err(RingBufferError::InvalidBuffer);
        }

        // Use provided start_seq or default to current write position
        let start_seq = start_seq.unwrap_or_else(|| (*header).write_seq.load(Ordering::Acquire));
        let reader_id = (*header)
            .register_reader(start_seq, reliability)
            .ok_or(RingBufferError::TooManyReaders)?;

        Ok(Self {
            header,
            slots_base,
            slot_stride,
            capacity: capacity as u64,
            reader_id,
            reliability,
        })
    }

    /// Get a reference to the header.
    pub fn header(&self) -> &RingBufferHeader {
        unsafe { &*self.header }
    }

    /// Get the reader ID.
    pub fn reader_id(&self) -> usize {
        self.reader_id
    }

    /// Get this reader's current cursor position.
    pub fn cursor(&self) -> u64 {
        self.header().reader_cursors[self.reader_id].load(Ordering::Acquire)
    }

    /// Get this reader's reliability QoS.
    pub fn reliability(&self) -> ReliabilityKind {
        self.reliability
    }

    /// Skip to the latest position, discarding any missed messages.
    ///
    /// This is useful for BEST_EFFORT readers that have fallen behind.
    /// After calling this, the reader will only receive new messages.
    ///
    /// Returns the number of messages skipped.
    pub fn skip_to_latest(&self) -> u64 {
        let header = self.header();
        let my_cursor = header.reader_cursors[self.reader_id].load(Ordering::Acquire);
        let write_seq = header.write_seq.load(Ordering::Acquire);

        if write_seq > my_cursor {
            let skipped = write_seq - my_cursor;
            header.reader_cursors[self.reader_id].store(write_seq, Ordering::Release);
            skipped
        } else {
            0
        }
    }

    /// Try to recover from an overrun by skipping to the oldest available message.
    ///
    /// This is useful for BEST_EFFORT readers that have been overrun.
    /// Returns the number of messages that were lost.
    pub fn recover_from_overrun(&self) -> u64 {
        let header = self.header();
        let my_cursor = header.reader_cursors[self.reader_id].load(Ordering::Acquire);
        let write_seq = header.write_seq.load(Ordering::Acquire);

        // The oldest available message is at write_seq - capacity + 1
        // (or write_seq if buffer is empty)
        let oldest_available = if write_seq >= self.capacity {
            write_seq - self.capacity + 1
        } else {
            0
        };

        if my_cursor < oldest_available {
            let lost = oldest_available - my_cursor;
            header.reader_cursors[self.reader_id].store(oldest_available, Ordering::Release);
            lost
        } else {
            0
        }
    }

    /// Get the slot header at the given index.
    fn slot_header(&self, index: usize) -> &SlotHeader {
        unsafe {
            let ptr = self.slots_base.add(index * self.slot_stride) as *const SlotHeader;
            &*ptr
        }
    }

    /// Get a pointer to the data portion of a slot.
    fn slot_data_ptr(&self, index: usize) -> *const u8 {
        unsafe {
            self.slots_base
                .add(index * self.slot_stride)
                .add(core::mem::size_of::<SlotHeader>())
        }
    }

    /// Try to read the next message.
    ///
    /// Returns `Ok(data)` if a message was read, or an error if no data is available
    /// or if the reader has fallen behind (buffer wrapped).
    pub fn try_read(&self) -> Result<alloc::vec::Vec<u8>, RingBufferError> {
        let header = self.header();
        let my_cursor = header.reader_cursors[self.reader_id].load(Ordering::Acquire);
        let write_seq = header.write_seq.load(Ordering::Acquire);

        // Check if we have data to read
        if my_cursor >= write_seq {
            return Err(RingBufferError::NoData);
        }

        // Check for overrun (writer lapped us)
        if write_seq - my_cursor > self.capacity {
            return Err(RingBufferError::ReaderOverrun);
        }

        let slot_index = (my_cursor % self.capacity) as usize;
        let slot = self.slot_header(slot_index);

        // Verify the slot contains our expected sequence
        let slot_seq = slot.sequence.load(Ordering::Acquire);
        if slot_seq != my_cursor + 1 {
            // Slot hasn't been written yet or was overwritten
            if slot_seq > my_cursor + 1 {
                return Err(RingBufferError::ReaderOverrun);
            }
            return Err(RingBufferError::NoData);
        }

        // Read the data
        let length = slot.length.load(Ordering::Acquire) as usize;
        let mut data = alloc::vec![0u8; length];

        unsafe {
            let data_ptr = self.slot_data_ptr(slot_index);
            core::ptr::copy_nonoverlapping(data_ptr, data.as_mut_ptr(), length);
        }

        // Advance our cursor
        header.reader_cursors[self.reader_id].store(my_cursor + 1, Ordering::Release);

        Ok(data)
    }

    /// Check if there is data available to read.
    pub fn has_data(&self) -> bool {
        let header = self.header();
        let my_cursor = header.reader_cursors[self.reader_id].load(Ordering::Acquire);
        let write_seq = header.write_seq.load(Ordering::Acquire);
        my_cursor < write_seq
    }

    /// Get the number of messages available to read.
    pub fn available(&self) -> u64 {
        let header = self.header();
        let my_cursor = header.reader_cursors[self.reader_id].load(Ordering::Acquire);
        let write_seq = header.write_seq.load(Ordering::Acquire);
        write_seq.saturating_sub(my_cursor)
    }
}

impl Drop for RingBufferReader {
    fn drop(&mut self) {
        self.header().unregister_reader(self.reader_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn test_single_reader() {
        let capacity = 8u32;
        let slot_size = 64u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);
        let mut buffer = vec![0u8; size];

        let writer =
            unsafe { RingBufferWriter::init(buffer.as_mut_ptr(), size, capacity, slot_size) }
                .expect("Failed to init ring buffer");

        let reader = unsafe { RingBufferReader::new(buffer.as_ptr(), size) }
            .expect("Failed to create reader");

        // Write some data
        let data1 = b"Hello, World!";
        writer.try_write(data1).expect("Write failed");

        let data2 = b"Test message";
        writer.try_write(data2).expect("Write failed");

        // Read it back
        let read1 = reader.try_read().expect("Read failed");
        assert_eq!(&read1, data1);

        let read2 = reader.try_read().expect("Read failed");
        assert_eq!(&read2, data2);

        // No more data
        assert_eq!(reader.try_read(), Err(RingBufferError::NoData));
    }

    #[test]
    fn test_multiple_readers() {
        let capacity = 8u32;
        let slot_size = 64u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);
        let mut buffer = vec![0u8; size];

        let writer =
            unsafe { RingBufferWriter::init(buffer.as_mut_ptr(), size, capacity, slot_size) }
                .expect("Failed to init ring buffer");

        // Create multiple readers
        let reader1 = unsafe { RingBufferReader::new(buffer.as_ptr(), size) }
            .expect("Failed to create reader1");
        let reader2 = unsafe { RingBufferReader::new(buffer.as_ptr(), size) }
            .expect("Failed to create reader2");
        let reader3 = unsafe { RingBufferReader::new(buffer.as_ptr(), size) }
            .expect("Failed to create reader3");

        assert_eq!(reader1.reader_id(), 0);
        assert_eq!(reader2.reader_id(), 1);
        assert_eq!(reader3.reader_id(), 2);

        // Write data
        let data = b"Broadcast message";
        writer.try_write(data).expect("Write failed");

        // All readers should receive the same data
        let read1 = reader1.try_read().expect("Read1 failed");
        let read2 = reader2.try_read().expect("Read2 failed");
        let read3 = reader3.try_read().expect("Read3 failed");

        assert_eq!(&read1, data);
        assert_eq!(&read2, data);
        assert_eq!(&read3, data);
    }

    #[test]
    fn test_slow_reliable_reader_blocks_writer() {
        let capacity = 4u32;
        let slot_size = 32u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);
        let mut buffer = vec![0u8; size];

        let writer =
            unsafe { RingBufferWriter::init(buffer.as_mut_ptr(), size, capacity, slot_size) }
                .expect("Failed to init ring buffer");

        // RELIABLE reader should block the writer
        let _slow_reader = unsafe {
            RingBufferReader::new_with_reliability(buffer.as_ptr(), size, ReliabilityKind::Reliable, None)
        }
        .expect("Failed to create reader");

        // Fill the buffer
        for i in 0..capacity {
            writer
                .try_write(format!("msg{}", i).as_bytes())
                .expect("Write failed");
        }

        // Next write should fail (slow RELIABLE reader hasn't read anything)
        assert_eq!(
            writer.try_write(b"overflow"),
            Err(RingBufferError::BufferFull)
        );
    }

    #[test]
    fn test_slow_besteffort_reader_does_not_block_writer() {
        let capacity = 4u32;
        let slot_size = 32u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);
        let mut buffer = vec![0u8; size];

        let writer =
            unsafe { RingBufferWriter::init(buffer.as_mut_ptr(), size, capacity, slot_size) }
                .expect("Failed to init ring buffer");

        // BEST_EFFORT reader should NOT block the writer
        let slow_reader = unsafe {
            RingBufferReader::new_with_reliability(
                buffer.as_ptr(),
                size,
                ReliabilityKind::BestEffort,
                None,
            )
        }
        .expect("Failed to create reader");

        // Fill the buffer - should succeed even though reader is slow
        for i in 0..capacity {
            writer
                .try_write(format!("msg{}", i).as_bytes())
                .expect("Write failed");
        }

        // Writer should NOT be blocked - can overwrite
        writer
            .try_write(b"overflow")
            .expect("BEST_EFFORT reader should not block writer");

        // Reader should detect overrun
        assert_eq!(slow_reader.try_read(), Err(RingBufferError::ReaderOverrun));

        // Reader can recover by skipping to latest
        let skipped = slow_reader.skip_to_latest();
        assert!(skipped > 0);

        // Now reader should be able to read the NEXT message written
        writer.try_write(b"new message").expect("Write failed");
        let data = slow_reader.try_read().expect("Read failed after recovery");
        assert_eq!(&data, b"new message");
    }

    #[test]
    fn test_fast_reader_allows_writes() {
        let capacity = 4u32;
        let slot_size = 32u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);
        let mut buffer = vec![0u8; size];

        let writer =
            unsafe { RingBufferWriter::init(buffer.as_mut_ptr(), size, capacity, slot_size) }
                .expect("Failed to init ring buffer");

        let reader = unsafe { RingBufferReader::new(buffer.as_ptr(), size) }
            .expect("Failed to create reader");

        // Write and read in a loop - should never block
        for i in 0..100 {
            writer
                .try_write(format!("msg{}", i).as_bytes())
                .expect("Write failed");
            let data = reader.try_read().expect("Read failed");
            assert_eq!(data, format!("msg{}", i).as_bytes());
        }
    }

    #[test]
    fn test_reader_unregister() {
        let capacity = 4u32;
        let slot_size = 32u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);
        let mut buffer = vec![0u8; size];

        let writer =
            unsafe { RingBufferWriter::init(buffer.as_mut_ptr(), size, capacity, slot_size) }
                .expect("Failed to init ring buffer");

        {
            // Use RELIABLE reader so it blocks the writer
            let _slow_reader = unsafe {
                RingBufferReader::new_with_reliability(
                    buffer.as_ptr(),
                    size,
                    ReliabilityKind::Reliable,
                    None,
                )
            }
            .expect("Failed to create reader");

            // Fill buffer
            for i in 0..capacity {
                writer.try_write(format!("msg{}", i).as_bytes()).unwrap();
            }

            // Can't write more (RELIABLE reader blocks)
            assert!(writer.try_write(b"overflow").is_err());

            // Reader drops here, unregistering
        }

        // Now we should be able to write (no readers to block us)
        writer
            .try_write(b"after drop")
            .expect("Write after drop failed");
    }

    #[test]
    fn test_concurrent_readers() {
        let capacity = 256u32;
        let slot_size = 64u32;
        let size = RingBufferWriter::required_size(capacity, slot_size);

        // Allocate buffer on heap and leak it to get a stable pointer
        // This is safe for testing - the memory will be freed when the process exits
        let buffer = Box::into_raw(vec![0u8; size].into_boxed_slice());
        let buffer_ptr = buffer as *mut u8 as usize; // Convert to usize for Send

        // Initialize buffer (single-threaded)
        let writer = unsafe {
            RingBufferWriter::init(buffer_ptr as *mut u8, size, capacity, slot_size)
                .expect("Failed to init")
        };

        let num_readers = 4;
        let num_messages = 100;

        // Spawn readers first so they're registered before writing starts
        let reader_handles: Vec<_> = (0..num_readers)
            .map(|_| {
                thread::spawn(move || {
                    let reader = unsafe { RingBufferReader::new(buffer_ptr as *const u8, size) }
                        .expect("Reader creation failed");

                    let mut count = 0;
                    let mut attempts = 0;
                    const MAX_ATTEMPTS: usize = 1_000_000;

                    while count < num_messages && attempts < MAX_ATTEMPTS {
                        if reader.try_read().is_ok() {
                            count += 1;
                        } else {
                            attempts += 1;
                            thread::yield_now();
                        }
                    }
                    count
                })
            })
            .collect();

        // Give readers time to register
        thread::sleep(std::time::Duration::from_millis(10));

        // Write messages
        for i in 0..num_messages {
            let mut attempts = 0;
            while writer.try_write(format!("msg{}", i).as_bytes()).is_err() {
                attempts += 1;
                if attempts > 10000 {
                    panic!("Writer stuck at message {}", i);
                }
                thread::yield_now();
            }
        }

        // Wait for all readers
        for handle in reader_handles {
            let count = handle.join().unwrap();
            assert_eq!(count, num_messages);
        }

        // Clean up the leaked buffer
        unsafe {
            drop(Box::from_raw(buffer));
        }
    }
}
