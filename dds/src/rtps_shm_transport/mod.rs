//! Shared memory primitives for same-host DDS communication.
//!
#![allow(unsafe_code)]
//!
//! This module provides shared memory primitives used by the UDP transport
//! for efficient inter-process communication when DDS participants are on
//! the same host.
//!
//! # Architecture
//!
//! Each participant creates a shared memory segment containing a ring buffer.
//! Remote participants on the same host can open this segment and read from it.
//! The ring buffer supports multiple concurrent readers (subscribers).
//!
//! # Features
//!
//! - **Single-producer, multiple-consumer**: One writer, many readers per segment
//! - **Lock-free**: Uses atomic operations for synchronization
//! - **Efficient**: Futex-based notification (Linux) for low-latency wakeups
//! - **Crash recovery**: Heartbeat mechanism detects dead participants

extern crate alloc;

mod ring_buffer;
mod shared_memory;
mod sync;

pub use ring_buffer::{
    RingBufferError, RingBufferHeader, RingBufferReader, RingBufferWriter, MAX_READERS,
};
pub use shared_memory::{
    segment_name, segment_name_from_locator, segment_name_hash, shm_receiver_loop,
    OwnedShmSegment, RemoteShmSegment, ShmError, ShmSegmentReceiver, DEFAULT_CAPACITY,
    DEFAULT_SLOT_SIZE, HEARTBEAT_TIMEOUT_MS,
};
pub use sync::{futex_wait, futex_wake, futex_wake_all, ShmNotify};
