//! Error types.

use thiserror::Error;

/// The error a callback subscriber may return.
///
/// Any `Error + Send + Sync` converts into it, so `?` works inside handlers.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;

/// Why a callback subscriber failed to handle an event.
///
/// Delivered to the subscriber's `on_error` callback (see
/// [`EventBus::subscribe_with`](crate::EventBus::subscribe_with)); without one the failure
/// is dropped.
///
/// The `Error` and `Panic` variants carry the text of user code as it was raised (the handler's
/// error, the panic message), unredacted: redact it before logging when handlers may fail or
/// panic with sensitive data.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum HandlerFailure {
    /// The handler returned an error.
    #[error("handler returned an error: {0}")]
    Error(#[source] HandlerError),
    /// The handler panicked; carries the panic message.
    #[error("handler panicked: {0}")]
    Panic(String),
    /// The handler published nested events on its own bus that were dropped because a nesting
    /// limit was reached (see [`EventBus::MAX_NESTED_EVENTS`](crate::EventBus::MAX_NESTED_EVENTS)
    /// and [`EventBus::MAX_NESTED_DEPTH`](crate::EventBus::MAX_NESTED_DEPTH)). Reported after
    /// the handler returns, in addition to any error or panic of the same call.
    #[error("{count} nested publish(es) dropped: nesting limit reached")]
    NestedPublishRejected {
        /// How many nested publishes of this call were dropped.
        count: usize,
    },
}

/// A strict stream's buffer overflowed.
///
/// Delivered once, as the last item of a [`StrictEventStream`](crate::StrictEventStream),
/// after the events that were already queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
#[error("stream buffer overflow: capacity of {capacity} events exceeded")]
pub struct BufferOverflowError {
    /// The capacity of the stream that overflowed.
    pub capacity: usize,
}

impl BufferOverflowError {
    pub(crate) fn new(capacity: usize) -> Self {
        Self { capacity }
    }
}

/// One or more panics while the bus was closing (subscriber drops or `on_close` listeners).
///
/// Reports each panic raised while [`close`](crate::EventBus::close) dropped a cleared
/// subscriber (the `Drop` of values a callback captured) and each panic of an `on_close`
/// listener. The bus is closed regardless: streams ended, subscriptions cleared, and every
/// listener ran. The messages are the raw panic text of user code, unredacted.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
#[error("{} panic(s) while closing the bus: {}", .failures.len(), .failures.join("; "))]
pub struct CloseError {
    /// One message per panic: first each panicking subscriber drop (prefixed
    /// `subscriber drop panicked: `), then each panicking listener in registration order.
    pub failures: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflow_error_names_the_capacity() {
        let error = BufferOverflowError::new(8);
        assert_eq!(error.capacity, 8);
        assert!(error.to_string().contains('8'));
    }

    #[test]
    fn close_error_lists_every_failure() {
        let error = CloseError {
            failures: vec!["a".to_owned(), "b".to_owned()],
        };
        assert_eq!(error.to_string(), "2 panic(s) while closing the bus: a; b");
        let drop_only = CloseError {
            failures: vec!["subscriber drop panicked: x".to_owned()],
        };
        assert_eq!(
            drop_only.to_string(),
            "1 panic(s) while closing the bus: subscriber drop panicked: x"
        );
    }

    #[test]
    fn handler_failure_displays_and_exposes_its_source() {
        let failure = HandlerFailure::Error("boom".into());
        assert_eq!(failure.to_string(), "handler returned an error: boom");
        assert_eq!(
            std::error::Error::source(&failure).map(ToString::to_string),
            Some("boom".to_owned())
        );
        assert!(std::error::Error::source(&failure).is_some());
        let panic = HandlerFailure::Panic("bang".to_owned());
        assert_eq!(panic.to_string(), "handler panicked: bang");
        assert!(std::error::Error::source(&panic).is_none());
        let nested = HandlerFailure::NestedPublishRejected { count: 3 };
        assert_eq!(
            nested.to_string(),
            "3 nested publish(es) dropped: nesting limit reached"
        );
        assert!(std::error::Error::source(&nested).is_none());
    }
}
