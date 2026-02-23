//! Shared memory transport for same-host DDS communication.
//!
#![allow(unsafe_code)]
//!
//! This module provides a shared memory transport that can be used for
//! efficient inter-process communication when DDS participants are on
//! the same host. Discovery still uses UDP, but data messages are
//! transmitted via shared memory ring buffers.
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
//!
//! # Usage
//!
//! This transport is typically used via the hybrid transport, which
//! automatically selects shared memory for same-host communication
//! and UDP for remote communication.

extern crate alloc;

mod ring_buffer;
mod shared_memory;
mod sync;

pub use ring_buffer::{
    RingBufferError, RingBufferHeader, RingBufferReader, RingBufferWriter, MAX_READERS,
};
pub use shared_memory::{
    segment_name, segment_name_hash, OwnedShmSegment, RemoteShmSegment, ShmError,
    DEFAULT_CAPACITY, DEFAULT_SLOT_SIZE, HEARTBEAT_TIMEOUT_MS,
};
pub use sync::{futex_wait, futex_wake, futex_wake_all, ShmNotify};
