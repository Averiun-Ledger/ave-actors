//! # Errors module
//!
//! This module defines error types for the actor system using `thiserror`.

use crate::ActorPath;
use thiserror::Error;

/// Error type for the actor system.
///
/// Equality is intentionally not implemented: variants carry free-text
/// reasons, so structural equality would be fragile. Match on variants
/// with `matches!` instead.
#[derive(Clone, Debug, Error)]
pub enum Error {
    // ===== Actor Lifecycle Errors =====
    /// Actor already exists at the specified path.
    ///
    /// This error indicates an attempt to create an actor at a path
    /// that is already occupied.
    #[error("actor '{path}' already exists")]
    Exists {
        /// The path where the actor already exists.
        path: ActorPath,
    },

    /// Actor not found at the specified path.
    ///
    /// This error indicates that no actor exists at the requested path.
    #[error("actor '{path}' not found")]
    NotFound {
        /// The path where the actor was expected but not found.
        path: ActorPath,
    },

    /// Actor creation was attempted while the system was stopping or already stopped.
    #[error("actor system is stopping or stopped")]
    SystemStopped,

    /// Invalid actor or system configuration supplied by the user.
    #[error("invalid configuration for {component}: {reason}")]
    InvalidConfiguration {
        /// Component affected (e.g. "actor mailbox").
        component: String,
        /// Human-readable reason.
        reason: String,
    },

    // ===== Message Passing Errors =====
    /// Failed to send a message to an actor.
    ///
    /// This error occurs when a message cannot be delivered to an actor's mailbox.
    #[error("failed to send message: {reason}")]
    Send {
        /// The reason why message sending failed.
        reason: String,
    },

    /// Actor returned an unexpected response type.
    ///
    /// This error occurs when an actor's response doesn't match the expected type.
    #[error(
        "actor '{path}' returned unexpected response, expected: {expected}"
    )]
    UnexpectedResponse {
        /// The path of the actor that sent the unexpected response.
        path: ActorPath,
        /// Description of the expected response type.
        expected: String,
    },

    /// A store operation failed.
    ///
    /// This error covers various store operations that don't fit into
    /// more specific error categories.
    #[error("store operation '{operation}' failed: {reason}")]
    StoreOperation {
        /// The operation that was being performed.
        operation: String,
        /// The reason why the operation failed.
        reason: String,
        /// Backend-specific numeric code (for example the SQLite result
        /// code), preserved so callers can distinguish retryable failures
        /// from corruption without parsing `reason`.
        code: Option<i32>,
    },

    /// A fan-out delivery reached only part of its targets.
    ///
    /// `delivered` lists the paths that accepted the message; `failed`
    /// lists the paths that rejected it together with the reason. Callers
    /// can retry only the failed subset instead of blindly duplicating the
    /// whole broadcast.
    #[error(
        "partial delivery: {} delivered, {} failed",
        delivered.len(),
        failed.len()
    )]
    PartialDelivery {
        /// Paths that accepted the message.
        delivered: Vec<ActorPath>,
        /// Paths that rejected it, with the failure reason.
        failed: Vec<(ActorPath, String)>,
    },

    // ===== Helper Errors =====
    /// Failed to access a helper.
    ///
    /// This error occurs when a required helper cannot be accessed.
    #[error("failed to access helper '{name}': {reason}")]
    Helper {
        /// The name of the helper that could not be accessed.
        name: String,
        /// The reason why helper access failed.
        reason: String,
    },

    // ===== Shutdown Errors =====
    /// The actor was stopped before processing this message.
    ///
    /// This error occurs when an actor is shutting down and discards
    /// non-critical messages from its mailbox.
    #[error("actor stopped before processing message")]
    ActorStopped,

    /// The actor's mailbox is full and the configured overflow strategy is
    /// `Fail`.
    #[error("actor mailbox is full")]
    MailboxFull,

    /// The ask request timed out before the actor responded.
    #[error("ask timed out after {duration:?}")]
    Timeout {
        /// How long the caller waited.
        duration: std::time::Duration,
    },

    // ===== Functional Errors =====
    /// A recoverable functional error.
    ///
    /// This error indicates a problem that doesn't compromise the system's
    /// overall operation and may be recoverable.
    #[error("{description}")]
    Functional {
        /// Description of the functional error.
        description: String,
    },

    /// A critical functional error.
    ///
    /// This error indicates a problem that compromises the system's operation
    /// and requires intervention.
    #[error("critical: {description}")]
    FunctionalCritical {
        /// Description of the critical error.
        description: String,
    },
}
