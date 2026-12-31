//! Mirrors the `README.md` examples that the `include_str!` doctests cannot run.
//!
//! The time-based operators example is marked `ignore` in the README because the doctests
//! also build without the `time` feature; this copy keeps it compiling and passing (under
//! paused time instead of `#[tokio::main]`). Keep the body identical to the README block.

#![cfg(feature = "time")]

use std::time::Duration;

use futures_util::StreamExt;
use pawells_events::{EventBus, EventStreamExt};

#[tokio::test(start_paused = true)]
async fn time_based_operators() {
    let bus = EventBus::new();

    // The latest event once the bus has been quiet for 300 ms.
    let mut settled = bus.stream().debounce(Duration::from_millis(300));
    // At most one event per 100 ms: the first at once, then the latest of each window.
    let mut smoothed = bus.stream().throttle(Duration::from_millis(100));

    for n in 1..=3 {
        bus.publish(n);
    }
    assert_eq!(smoothed.next().await, Some(1));
    assert_eq!(smoothed.next().await, Some(3));
    assert_eq!(settled.next().await, Some(3));
}
