//! Bus-level counters of dropped nested publishes.

use std::sync::{Arc, Mutex};

use pawells_events::{EventBus, EventFilter, HandlerFailure, NestedDrops};

fn counts(bus: &EventBus<u32>, depth: u64, queue: u64) {
    let drops = bus.dropped_nested();
    assert_eq!((drops.depth, drops.queue), (depth, queue));
}

#[test]
fn starts_at_zero() {
    let bus = EventBus::<u32>::new();
    assert_eq!(bus.dropped_nested(), NestedDrops::default());
    assert_eq!(bus.dropped_nested().total(), 0);
}

#[test]
fn plain_subscribe_queue_overflow_is_counted() {
    let bus = EventBus::<u32>::new();
    let inner = bus.clone();
    let _sub = bus.subscribe(move |event| {
        if *event == 0 {
            let limit = u32::try_from(EventBus::<u32>::MAX_NESTED_EVENTS).unwrap();
            for n in 1..=limit + 5 {
                inner.publish(n);
            }
        }
        Ok(())
    });
    bus.publish(0);
    counts(&bus, 0, 5);
    assert_eq!(bus.dropped_nested().total(), 5);
}

#[test]
fn plain_subscribe_depth_overflow_is_counted() {
    let bus = EventBus::<u32>::new();
    let inner = bus.clone();
    let _sub = bus.subscribe(move |event| {
        inner.publish(event + 1);
        Ok(())
    });
    bus.publish(0);
    // Depths 0..=MAX are delivered; the publish one deeper is rejected, and the chain ends.
    counts(&bus, 1, 0);
}

#[test]
fn subscribe_with_reports_and_counts() {
    let bus = EventBus::<u32>::new();
    let inner = bus.clone();
    let reported = Arc::new(Mutex::new(0usize));
    let sink = Arc::clone(&reported);
    let _sub = bus.subscribe_with(
        move |event| {
            inner.publish(event + 1);
            Ok(())
        },
        move |failure| {
            if let HandlerFailure::NestedPublishRejected { count } = failure {
                *sink.lock().unwrap() += count;
            }
        },
    );
    bus.publish(0);
    assert_eq!(*reported.lock().unwrap(), 1);
    counts(&bus, 1, 0);
}

#[test]
fn stream_filter_publishes_are_counted() {
    let bus = EventBus::<u32>::new();
    let inner = bus.clone();
    let _stream = bus.filtered_stream(EventFilter::new(move |event: &u32| {
        inner.publish(event + 1);
        true
    }));
    bus.publish(0);
    counts(&bus, 1, 0);
}

/// The deepest delivered event (depth `MAX_NESTED_DEPTH`) publishes while the queue holds the
/// most it can at that point (`MAX_NESTED_EVENTS - 1`: the event itself was popped). Every
/// such publish is too deep, so only the depth counter moves. The case where the queue is
/// completely full at that depth is unreachable through the public API and is covered by the
/// unit test `a_publish_over_both_limits_counts_as_a_depth_rejection` in `src/bus.rs`.
#[test]
fn a_publish_at_the_depth_limit_with_a_loaded_queue_counts_only_depth() {
    let depth = u32::try_from(EventBus::<u32>::MAX_NESTED_DEPTH).unwrap();
    let fillers = u32::try_from(EventBus::<u32>::MAX_NESTED_EVENTS).unwrap() - 1;
    const FILLER: u32 = 1_000_000;
    let bus = EventBus::<u32>::new();
    let inner = bus.clone();
    let _sub = bus.subscribe(move |event| {
        if *event + 1 == depth {
            // Depth MAX - 1: queue the deepest event first, then fill the queue.
            inner.publish(depth);
            for _ in 0..fillers {
                inner.publish(FILLER);
            }
        } else if *event < depth {
            inner.publish(event + 1);
        } else if *event == depth {
            // Depth MAX with `fillers` events still queued: three publishes, all too deep.
            for _ in 0..3 {
                inner.publish(FILLER);
            }
        }
        Ok(())
    });
    bus.publish(0);
    counts(&bus, 3, 0);
}

#[test]
fn buses_count_independently_and_close_keeps_counts() {
    let a = EventBus::<u32>::new();
    let b = EventBus::<u32>::new();
    let inner = a.clone();
    let _sub = a.subscribe(move |event| {
        inner.publish(event + 1);
        Ok(())
    });
    a.publish(0);
    assert_eq!(a.dropped_nested().depth, 1);
    assert_eq!(b.dropped_nested(), NestedDrops::default());

    let clone = a.clone();
    assert_eq!(clone.dropped_nested(), a.dropped_nested());
    assert!(a.close().is_ok());
    assert_eq!(a.dropped_nested().depth, 1);
}
