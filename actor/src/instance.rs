//! Identity of one actor incarnation.
//!
//! A path names a *slot*; an incarnation is one concrete runner occupying
//! that slot. The identifier is stable across supervised restarts of the
//! same runner (the runner keeps its mailbox and resources) and changes
//! when a new actor is created at the same path. Registry cleanup, watch
//! entries, timers and router membership compare this identifier so a
//! late action from a terminated incarnation can never remove or deliver
//! to its successor.

use std::sync::atomic::{AtomicU64, Ordering};

/// Unique identifier for one actor incarnation.
///
/// Values are process-local and monotonic. They are not persisted and
/// must not be compared across processes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ActorInstanceId(u64);

impl ActorInstanceId {
    /// Allocates a fresh identifier.
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// Returns the raw numeric value (useful for diagnostics/tests).
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for ActorInstanceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
