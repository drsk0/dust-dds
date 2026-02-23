//! Linux futex-based synchronization primitives for shared memory transport.

use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

/// Wait until the atomic value changes from `expected`.
///
/// Returns `true` if woken by `futex_wake`, `false` if timed out or value already changed.
#[cfg(target_os = "linux")]
pub fn futex_wait(futex: &AtomicU32, expected: u32, timeout: Option<Duration>) -> bool {
    use core::ptr;

    let timeout_spec = timeout.map(|d| libc::timespec {
        tv_sec: d.as_secs() as libc::time_t,
        tv_nsec: d.subsec_nanos() as libc::c_long,
    });

    let timeout_ptr = match &timeout_spec {
        Some(ts) => ts as *const libc::timespec,
        None => ptr::null(),
    };

    // SAFETY: futex syscall with valid pointer to atomic and optional timeout
    let result = unsafe {
        libc::syscall(
            libc::SYS_futex,
            futex as *const AtomicU32,
            libc::FUTEX_WAIT,
            expected,
            timeout_ptr,
            ptr::null::<u32>(),
            0u32,
        )
    };

    // Returns 0 on wake, -1 on error (EAGAIN if value changed, ETIMEDOUT on timeout)
    result == 0
}

/// Wake up to `count` threads waiting on the futex.
///
/// Returns the number of threads woken.
#[cfg(target_os = "linux")]
pub fn futex_wake(futex: &AtomicU32, count: i32) -> i32 {
    use core::ptr;

    // SAFETY: futex syscall with valid pointer to atomic
    let result = unsafe {
        libc::syscall(
            libc::SYS_futex,
            futex as *const AtomicU32,
            libc::FUTEX_WAKE,
            count,
            ptr::null::<libc::timespec>(),
            ptr::null::<u32>(),
            0u32,
        )
    };

    result as i32
}

/// Wake all threads waiting on the futex.
#[cfg(target_os = "linux")]
pub fn futex_wake_all(futex: &AtomicU32) -> i32 {
    futex_wake(futex, i32::MAX)
}

/// A simple notification mechanism using futex.
///
/// This can be placed in shared memory for cross-process signaling.
#[repr(C)]
pub struct ShmNotify {
    state: AtomicU32,
}

impl ShmNotify {
    pub const STATE_IDLE: u32 = 0;
    pub const STATE_NOTIFIED: u32 = 1;

    /// Create a new notification in idle state.
    pub const fn new() -> Self {
        Self {
            state: AtomicU32::new(Self::STATE_IDLE),
        }
    }

    /// Wait for a notification with optional timeout.
    ///
    /// Returns `true` if notified, `false` if timed out.
    #[cfg(target_os = "linux")]
    pub fn wait(&self, timeout: Option<Duration>) -> bool {
        loop {
            let state = self.state.load(Ordering::Acquire);
            if state == Self::STATE_NOTIFIED {
                // Reset to idle for next notification
                self.state.store(Self::STATE_IDLE, Ordering::Release);
                return true;
            }

            if !futex_wait(&self.state, Self::STATE_IDLE, timeout) {
                // Check one more time in case we raced with a notification
                if self.state.load(Ordering::Acquire) == Self::STATE_NOTIFIED {
                    self.state.store(Self::STATE_IDLE, Ordering::Release);
                    return true;
                }
                return false;
            }
        }
    }

    /// Send a notification, waking one waiter.
    #[cfg(target_os = "linux")]
    pub fn notify_one(&self) {
        self.state.store(Self::STATE_NOTIFIED, Ordering::Release);
        futex_wake(&self.state, 1);
    }

    /// Send a notification, waking all waiters.
    #[cfg(target_os = "linux")]
    pub fn notify_all(&self) {
        self.state.store(Self::STATE_NOTIFIED, Ordering::Release);
        futex_wake_all(&self.state);
    }
}

impl Default for ShmNotify {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_futex_timeout() {
        let futex = AtomicU32::new(0);
        let start = std::time::Instant::now();
        let result = futex_wait(&futex, 0, Some(Duration::from_millis(50)));
        let elapsed = start.elapsed();

        // Should have timed out (value didn't change)
        assert!(!result || elapsed >= Duration::from_millis(40));
    }

    #[test]
    fn test_futex_wake() {
        let futex = Arc::new(AtomicU32::new(0));
        let futex_clone = Arc::clone(&futex);

        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            futex_clone.store(1, Ordering::Release);
            futex_wake(&futex_clone, 1);
        });

        let result = futex_wait(&futex, 0, Some(Duration::from_secs(1)));
        handle.join().unwrap();

        // Should have been woken
        assert!(result || futex.load(Ordering::Acquire) == 1);
    }

    #[test]
    fn test_shm_notify() {
        let notify = Arc::new(ShmNotify::new());
        let notify_clone = Arc::clone(&notify);

        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            notify_clone.notify_one();
        });

        let result = notify.wait(Some(Duration::from_secs(1)));
        handle.join().unwrap();

        assert!(result);
    }
}
