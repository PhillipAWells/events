//! An in-process publish/subscribe event bus with backpressured streams.
//!
//! [`EventBus`] fans each published event out to callback subscribers and to stream
//! subscribers:
//!
//! * [`subscribe`](EventBus::subscribe) registers a callback that runs inline on the
//!   publisher's thread. Errors and panics are isolated per subscriber.
//! * [`stream`](EventBus::stream), [`bounded_stream`](EventBus::bounded_stream),
//!   [`strict_stream`](EventBus::strict_stream) and
//!   [`unbounded_stream`](EventBus::unbounded_stream) return [`futures_core::Stream`]s with a
//!   default-sized queue that drops the oldest event when full, a queue of your chosen capacity
//!   and drop policy, a queue that reports overflow, and an unbounded queue, respectively.
//! * [`close`](EventBus::close) ends the streams, clears the subscriptions and runs the
//!   [`on_close`](EventBus::on_close) listeners.
//! * [`EventFilter`] is a composable predicate for selecting events.
//! * [`partition`](EventBus::partition) splits one subscription into two streams.
//! * [`EventStreamExt`] adds operators to any stream: [`group_by_key`](EventStreamExt::group_by_key)
//!   always, and `debounce` / `throttle` with the `time` feature.
//!
//! The core has no async-runtime dependency: it uses wakers and [`futures_core::Stream`] only,
//! so any executor can drive the streams. The optional `time` feature adds the time-based
//! operators, which need tokio's timer.
//!
//! For everything else use the combinators of `futures_util::StreamExt`: `map` and `filter`
//! transform events, `chunks` batches them into fixed-size `Vec`s.
//!
//! # Examples
//!
//! ```
//! use std::num::NonZeroUsize;
//! use pawells_events::{DropPolicy, EventBus};
//! use futures_util::{FutureExt, StreamExt};
//!
//! let bus = EventBus::new();
//! let mut latest = bus.bounded_stream(NonZeroUsize::new(1).unwrap(), DropPolicy::DropOldest);
//!
//! bus.publish("a");
//! bus.publish("b");
//!
//! assert_eq!(latest.next().now_or_never(), Some(Some("b")));
//! assert_eq!(latest.dropped(), 1);
//! ```

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]
#![cfg_attr(
    not(test),
    deny(clippy::print_stdout, clippy::print_stderr, clippy::dbg_macro)
)]

mod bus;
mod channel;
mod error;
mod filter;
mod locks;
mod operators;
mod partition;
mod stream;
mod subscription;

pub use bus::{EventBus, NestedDrops};
pub use error::{BufferOverflowError, CloseError, HandlerError, HandlerFailure};
pub use filter::EventFilter;
#[cfg(feature = "time")]
pub use operators::{Debounce, Throttle};
pub use operators::{EventStreamExt, GroupByKey};
pub use stream::{DropPolicy, EventStream, StrictEventStream};
pub use subscription::Subscription;

/// Compiles and runs the fenced `rust` blocks of `README.md` under `cargo test --doc`.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
