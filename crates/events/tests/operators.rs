//! Stream operators and bus partitioning driven through the public API.
//!
//! The `timing` module (debounce, throttle) needs the `time` feature, which is off by
//! default: run `cargo test -p pawells-events --all-features`, or it is skipped.

use std::num::NonZeroUsize;
use std::time::Duration;

use futures_util::{FutureExt, StreamExt};
use pawells_events::{DropPolicy, EventBus, EventStreamExt};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

fn cap(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

#[tokio::test]
async fn chunks_batches_a_bounded_stream_with_a_final_partial_batch() {
    let bus = EventBus::new();
    let stream = bus.bounded_stream(cap(16), DropPolicy::DropOldest);
    for n in 1..=7 {
        bus.publish(n);
    }
    bus.close().unwrap();
    let batches: Vec<_> = stream.chunks(3).collect().await;
    assert_eq!(batches, [vec![1, 2, 3], vec![4, 5, 6], vec![7]]);
}

#[tokio::test]
async fn chunks_never_yields_an_empty_batch() {
    let bus = EventBus::<u32>::new();
    let stream = bus.stream();
    bus.close().unwrap();
    let batches: Vec<Vec<u32>> = stream.chunks(3).collect().await;
    assert!(batches.is_empty());
}

#[tokio::test]
async fn group_by_key_flushes_at_size_and_the_rest_at_the_end_in_first_seen_order() {
    let bus = EventBus::new();
    let groups = bus
        .stream()
        .group_by_key(|event: &(char, u32)| event.0, cap(2));
    let events = [
        ('b', 1),
        ('a', 1),
        ('b', 2),
        ('c', 1),
        ('a', 2),
        ('d', 1),
        ('c', 2),
        ('e', 1),
    ];
    for event in events {
        bus.publish(event);
    }
    bus.close().unwrap();

    let out: Vec<_> = groups.collect().await;
    let keys: Vec<_> = out.iter().map(|(key, _)| *key).collect();
    assert_eq!(keys, ['b', 'a', 'c', 'd', 'e']);
    assert_eq!(out[0].1, [('b', 1), ('b', 2)]);
    assert_eq!(out[3].1, [('d', 1)]);
}

#[tokio::test]
async fn group_by_key_waits_for_more_events_and_ends_with_the_bus() {
    let bus = EventBus::new();
    let mut groups = bus.stream().group_by_key(|n: &u32| n % 2, cap(2));
    bus.publish(1);
    bus.publish(3);
    assert_eq!(groups.next().now_or_never(), Some(Some((1, vec![1, 3]))));
    bus.publish(2);
    assert!(groups.next().now_or_never().is_none());
    bus.close().unwrap();
    assert_eq!(
        timeout(WAIT, groups.next()).await.unwrap(),
        Some((0, vec![2]))
    );
    assert_eq!(timeout(WAIT, groups.next()).await.unwrap(), None);
}

#[tokio::test]
async fn group_by_key_works_on_the_items_of_a_strict_stream() {
    let bus = EventBus::new();
    let strict = bus.strict_stream(cap(8));
    // `filter_map` yields a stream that is not `Unpin`; box-pin it before adding operators.
    let groups = Box::pin(strict.filter_map(|item| async move { item.ok() }))
        .group_by_key(|n: &u32| *n, cap(2));
    bus.publish(1);
    bus.publish(1);
    bus.close().unwrap();
    let out: Vec<_> = groups.collect().await;
    assert_eq!(out, [(1, vec![1, 1])]);
}

mod partition {
    use super::*;

    async fn drain<S: futures_core::Stream<Item = u32> + Unpin>(mut stream: S) -> Vec<u32> {
        let mut out = Vec::new();
        while let Some(Some(item)) = stream.next().now_or_never() {
            out.push(item);
        }
        out
    }

    #[tokio::test]
    async fn routes_every_event_to_exactly_one_side() {
        let bus = EventBus::new();
        let (small, large) = bus.partition(|n: &u32| *n < 10);
        for n in [1, 50, 2, 60, 3] {
            bus.publish(n);
        }
        assert_eq!(drain(small).await, [1, 2, 3]);
        assert_eq!(drain(large).await, [50, 60]);
    }

    #[tokio::test]
    async fn consuming_one_side_only_works_and_the_other_is_bounded() {
        let bus = EventBus::new();
        let (mut read, unread) = bus.partition(|n: &u32| n.is_multiple_of(2));
        for n in 0..3_000 {
            bus.publish(n);
            assert_eq!(read.next().now_or_never().flatten().is_some(), n % 2 == 0);
        }
        assert_eq!(unread.len(), 1_000);
        assert_eq!(unread.dropped(), 500);
        assert_eq!(read.dropped(), 0);
    }

    #[tokio::test]
    async fn a_full_side_discards_per_the_policy() {
        let bus = EventBus::new();
        let (low, high) = bus.partition_with(|n: &u32| *n < 10, cap(2), DropPolicy::DropNewest);
        for n in [1, 2, 3, 20, 21, 22] {
            bus.publish(n);
        }
        assert_eq!((low.dropped(), high.dropped()), (1, 1));
        assert_eq!(drain(low).await, [1, 2]);
        assert_eq!(drain(high).await, [20, 21]);
    }

    #[tokio::test]
    async fn the_subscription_is_released_when_both_sides_are_gone() {
        let bus = EventBus::<u32>::new();
        let (a, b) = bus.partition(|_| true);
        assert_eq!(bus.subscription_count(), 1);
        drop(a);
        assert_eq!(bus.subscription_count(), 1);
        drop(b);
        assert_eq!(bus.subscription_count(), 0);
    }

    #[tokio::test]
    async fn closing_the_bus_ends_both_sides() {
        let bus = EventBus::new();
        let (yes, no) = bus.partition(|n: &u32| *n > 1);
        let yes = tokio::spawn(async move { yes.collect::<Vec<_>>().await });
        let no = tokio::spawn(async move { no.collect::<Vec<_>>().await });
        tokio::task::yield_now().await;
        bus.publish(1);
        bus.publish(2);
        bus.close().unwrap();
        assert_eq!(timeout(WAIT, yes).await.unwrap().unwrap(), [2]);
        assert_eq!(timeout(WAIT, no).await.unwrap().unwrap(), [1]);
    }

    #[tokio::test]
    async fn a_pending_reader_is_woken_by_a_routed_event() {
        let bus = EventBus::new();
        let (mut yes, _no) = bus.partition(|n: &u32| *n > 1);
        let reader = tokio::spawn(async move { yes.next().await });
        tokio::task::yield_now().await;
        bus.publish(5);
        assert_eq!(timeout(WAIT, reader).await.unwrap().unwrap(), Some(5));
    }

    #[tokio::test]
    async fn a_panicking_predicate_is_contained_and_ends_both_sides() {
        let bus = EventBus::new();
        let (mut yes, mut no) = bus.partition(|n: &u32| {
            assert!(*n != 2, "predicate failure");
            *n == 1
        });
        bus.publish(1);
        bus.publish(2); // does not unwind into the publisher
        bus.publish(3);
        assert_eq!(bus.subscription_count(), 0);
        assert_eq!(yes.next().await, None);
        assert_eq!(no.next().await, None);
    }

    #[tokio::test]
    async fn closing_one_side_leaves_the_other_working() {
        let bus = EventBus::new();
        let (mut yes, mut no) = bus.partition(|n: &u32| *n > 1);
        no.close();
        assert_eq!(bus.subscription_count(), 1);
        bus.publish(1);
        bus.publish(2);
        assert_eq!(yes.next().now_or_never(), Some(Some(2)));
        assert_eq!(no.next().now_or_never(), Some(None));
    }

    #[tokio::test]
    async fn partitions_compose_with_other_operators() {
        let bus = EventBus::new();
        let (even, _odd) = bus.partition(|n: &u32| n.is_multiple_of(2));
        let batches = even.chunks(2);
        for n in 1..=6 {
            bus.publish(n);
        }
        bus.close().unwrap();
        let out: Vec<_> = batches.collect().await;
        assert_eq!(out, [vec![2, 4], vec![6]]);
    }
}

#[cfg(feature = "time")]
mod timing {
    use super::*;
    use tokio::time::advance;

    const QUIET: Duration = Duration::from_millis(100);

    #[tokio::test(start_paused = true)]
    async fn debounce_collapses_a_burst_on_a_bounded_stream() {
        let bus = EventBus::new();
        let mut debounced = bus
            .bounded_stream(cap(8), DropPolicy::DropOldest)
            .debounce(QUIET);
        for n in 1..=5 {
            bus.publish(n);
        }
        assert_eq!(debounced.next().await, Some(5));
        assert!(debounced.next().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn debounce_restarts_on_each_event_and_emits_once_per_burst() {
        let bus = EventBus::new();
        let mut debounced = bus.stream().debounce(QUIET);
        bus.publish("a");
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(80)).await;
        bus.publish("b");
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(80)).await;
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(30)).await;
        assert_eq!(debounced.next().now_or_never(), Some(Some("b")));
        assert!(debounced.next().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn debounce_flushes_the_pending_event_when_the_bus_closes() {
        let bus = EventBus::new();
        let mut debounced = bus.stream().debounce(QUIET);
        bus.publish(1);
        assert!(debounced.next().now_or_never().is_none());
        bus.close().unwrap();
        assert_eq!(debounced.next().await, Some(1));
        assert_eq!(debounced.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn debounce_wakes_a_task_waiting_on_it() {
        let bus = EventBus::new();
        let mut debounced = bus.stream().debounce(QUIET);
        let consumer = tokio::spawn(async move { debounced.next().await });
        tokio::task::yield_now().await;
        bus.publish(1);
        bus.publish(2);
        assert_eq!(consumer.await.unwrap(), Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_debounced_stream_unsubscribes() {
        let bus = EventBus::<u32>::new();
        let debounced = bus.stream().debounce(QUIET);
        assert_eq!(bus.subscription_count(), 1);
        drop(debounced);
        assert_eq!(bus.subscription_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn throttle_emits_the_leading_event_then_the_latest_per_window() {
        let bus = EventBus::new();
        let mut throttled = bus.stream().throttle(QUIET);
        for n in 1..=10 {
            bus.publish(n);
        }
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        assert!(throttled.next().now_or_never().is_none());
        assert_eq!(throttled.next().await, Some(10));

        bus.publish(11);
        bus.publish(12);
        assert!(throttled.next().now_or_never().is_none());
        assert_eq!(throttled.next().await, Some(12));
    }

    #[tokio::test(start_paused = true)]
    async fn throttle_lets_an_event_through_after_an_idle_window() {
        let bus = EventBus::new();
        let mut throttled = bus.stream().throttle(QUIET);
        bus.publish(1);
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        advance(QUIET * 3).await;
        bus.publish(2);
        assert_eq!(throttled.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn throttle_flushes_the_trailing_event_when_the_bus_closes() {
        let bus = EventBus::new();
        let mut throttled = bus.stream().throttle(QUIET);
        bus.publish(1);
        bus.publish(2);
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        assert!(throttled.next().now_or_never().is_none());
        bus.close().unwrap();
        assert_eq!(throttled.next().await, Some(2));
        assert_eq!(throttled.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn operators_compose_with_the_standard_combinators() {
        let bus = EventBus::new();
        let mut pipeline = bus
            .bounded_stream(cap(32), DropPolicy::DropOldest)
            .filter(|n: &u32| std::future::ready(n.is_multiple_of(2)))
            .map(|n| n * 10)
            .debounce(QUIET);
        for n in 1..=6 {
            bus.publish(n);
        }
        assert_eq!(pipeline.next().await, Some(60));
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_duration_passes_events_through() {
        let bus = EventBus::new();
        let mut debounced = bus.stream().debounce(Duration::ZERO);
        let mut throttled = bus.stream().throttle(Duration::ZERO);
        bus.publish(1);
        bus.publish(2);
        assert_eq!(debounced.next().now_or_never(), Some(Some(1)));
        assert_eq!(debounced.next().now_or_never(), Some(Some(2)));
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        assert_eq!(throttled.next().now_or_never(), Some(Some(2)));
    }
}
