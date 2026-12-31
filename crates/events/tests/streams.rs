//! Stream behaviour driven through the public API on a tokio runtime.

use std::num::NonZeroUsize;
use std::time::Duration;

use futures_core::stream::FusedStream;
use futures_util::{FutureExt, StreamExt};
use pawells_events::{DropPolicy, EventBus, EventFilter};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

fn cap(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

#[tokio::test]
async fn stream_yields_events_in_publish_order() {
    let bus = EventBus::new();
    let mut stream = bus.stream();
    for n in 0..5 {
        bus.publish(n);
    }
    assert_eq!(stream.len(), 5);
    for n in 0..5 {
        assert_eq!(timeout(WAIT, stream.next()).await.unwrap(), Some(n));
    }
    assert!(stream.is_empty());
}

#[tokio::test]
async fn stream_is_eager_and_ignores_earlier_events() {
    let bus = EventBus::new();
    bus.publish(1);
    let mut stream = bus.stream();
    bus.publish(2);
    assert_eq!(stream.next().await, Some(2));
}

#[tokio::test]
async fn pending_consumer_is_woken_by_a_publish() {
    let bus = EventBus::new();
    let mut stream = bus.stream();
    let consumer = tokio::spawn(async move { stream.next().await });
    tokio::task::yield_now().await;
    bus.publish("wake");
    assert_eq!(
        timeout(WAIT, consumer).await.unwrap().unwrap(),
        Some("wake")
    );
}

#[tokio::test]
async fn pending_consumer_ends_when_the_bus_closes() {
    let bus = EventBus::<u8>::new();
    let mut stream = bus.stream();
    let consumer = tokio::spawn(async move { stream.next().await });
    tokio::task::yield_now().await;
    bus.close().unwrap();
    assert_eq!(timeout(WAIT, consumer).await.unwrap().unwrap(), None);
}

#[tokio::test]
async fn several_streams_each_get_every_event() {
    let bus = EventBus::new();
    let mut a = bus.stream();
    let mut b = bus.stream();
    bus.publish(1);
    bus.publish(2);
    for stream in [&mut a, &mut b] {
        assert_eq!(stream.next().await, Some(1));
        assert_eq!(stream.next().await, Some(2));
    }
}

#[tokio::test]
async fn dropping_a_stream_unsubscribes_it() {
    let bus = EventBus::new();
    let stream = bus.stream();
    assert_eq!(bus.subscription_count(), 1);
    drop(stream);
    assert_eq!(bus.subscription_count(), 0);
    bus.publish(1);
}

#[tokio::test]
async fn closing_a_stream_discards_queued_events_and_ends_it() {
    let bus = EventBus::new();
    let mut stream = bus.stream();
    bus.publish(1);
    stream.close();
    assert_eq!(bus.subscription_count(), 0);
    bus.publish(2);
    assert_eq!(stream.next().await, None);
    assert!(stream.is_terminated());
    assert!(stream.is_empty());
}

#[tokio::test]
async fn bus_close_delivers_queued_events_then_ends() {
    let bus = EventBus::new();
    let mut stream = bus.stream();
    bus.publish(1);
    bus.publish(2);
    bus.close().unwrap();
    assert!(!stream.is_terminated());
    assert_eq!(stream.next().await, Some(1));
    assert_eq!(stream.next().await, Some(2));
    assert_eq!(stream.next().await, None);
    assert!(stream.is_terminated());
}

#[tokio::test]
async fn dropping_the_last_bus_handle_ends_the_streams() {
    let bus = EventBus::new();
    let mut stream = bus.stream();
    let clone = bus.clone();
    bus.publish(1);
    drop(bus);
    assert_eq!(stream.next().now_or_never(), Some(Some(1)));
    assert!(stream.next().now_or_never().is_none());
    drop(clone);
    assert_eq!(stream.next().now_or_never(), Some(None));
}

#[tokio::test]
async fn filtered_streams_only_queue_matching_events() {
    let bus = EventBus::new();
    let evens = bus.filtered_stream(EventFilter::new(|n: &u32| n.is_multiple_of(2)));
    let mut small_evens = bus.bounded_filtered_stream(
        EventFilter::new(|n: &u32| n.is_multiple_of(2)),
        cap(1),
        DropPolicy::DropNewest,
    );
    for n in 1..=6 {
        bus.publish(n);
    }
    assert_eq!(evens.len(), 3);
    assert_eq!(small_evens.len(), 1);
    // Rejected events are not overflow: only the 4 and 6 were dropped.
    assert_eq!(small_evens.dropped(), 2);
    assert_eq!(small_evens.next().await, Some(2));
}

#[tokio::test]
async fn drop_oldest_keeps_the_newest_events() {
    let bus = EventBus::new();
    let stream = bus.bounded_stream(cap(3), DropPolicy::DropOldest);
    for n in 1..=10 {
        bus.publish(n);
    }
    assert_eq!(stream.dropped(), 7);
    bus.close().unwrap();
    let rest: Vec<_> = stream.collect().await;
    assert_eq!(rest, [8, 9, 10]);
}

#[tokio::test]
async fn drop_newest_keeps_the_oldest_events() {
    let bus = EventBus::new();
    let mut stream = bus.bounded_stream(cap(3), DropPolicy::DropNewest);
    for n in 1..=10 {
        bus.publish(n);
    }
    assert_eq!(stream.dropped(), 7);
    assert_eq!(stream.next().await, Some(1));
    bus.close().unwrap();
    let rest: Vec<_> = stream.collect().await;
    assert_eq!(rest, [2, 3]);
}

#[tokio::test]
async fn capacity_one_edge_cases() {
    let bus = EventBus::new();
    let mut oldest = bus.bounded_stream(cap(1), DropPolicy::DropOldest);
    let mut newest = bus.bounded_stream(cap(1), DropPolicy::DropNewest);
    for n in 1..=3 {
        bus.publish(n);
    }
    assert_eq!(oldest.next().await, Some(3));
    assert_eq!(newest.next().await, Some(1));
    assert!(oldest.is_empty() && newest.is_empty());

    // A consumed slot accepts again.
    bus.publish(4);
    assert_eq!(oldest.next().await, Some(4));
    assert_eq!(newest.next().await, Some(4));
}

#[tokio::test]
async fn strict_stream_reports_overflow_after_the_queued_events() {
    let bus = EventBus::new();
    let mut stream = bus.strict_stream(cap(2));
    for n in 1..=4 {
        bus.publish(n);
    }
    // The overflowing stream unsubscribed itself.
    assert_eq!(bus.subscription_count(), 0);
    assert_eq!(stream.len(), 2);

    assert_eq!(stream.next().await.unwrap().unwrap(), 1);
    assert_eq!(stream.next().await.unwrap().unwrap(), 2);
    let overflow = stream.next().await.unwrap().unwrap_err();
    assert_eq!(overflow.capacity, 2);
    assert!(overflow.to_string().contains('2'));
    assert!(stream.next().await.is_none());
    assert!(stream.is_terminated());
}

#[test]
fn strict_stream_wakes_a_pending_consumer_and_yields_the_overflow_after_the_queued_event() {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use futures_core::Stream;

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let bus = EventBus::new();
    let mut stream = bus.strict_stream(cap(1));
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);

    // The empty stream registers the waker.
    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);

    // The first event wakes the waiting consumer; the third overflows capacity 1.
    bus.publish(1);
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    bus.publish(2);
    bus.publish(3);
    assert!(counter.0.load(Ordering::SeqCst) >= 1);
    // The overflowing stream unsubscribed itself.
    assert_eq!(bus.subscription_count(), 0);

    // The queued event first, then the overflow once, then the end.
    assert!(matches!(
        Pin::new(&mut stream).poll_next(&mut cx),
        Poll::Ready(Some(Ok(1)))
    ));
    let Poll::Ready(Some(Err(overflow))) = Pin::new(&mut stream).poll_next(&mut cx) else {
        panic!("expected the overflow error after the queued event");
    };
    assert_eq!(overflow.capacity, 1);
    assert!(matches!(
        Pin::new(&mut stream).poll_next(&mut cx),
        Poll::Ready(None)
    ));
    assert!(stream.is_terminated());
}

#[tokio::test]
async fn strict_stream_without_overflow_behaves_like_a_plain_stream() {
    let bus = EventBus::new();
    let mut stream = bus.strict_stream(cap(2));
    bus.publish(1);
    assert_eq!(stream.next().await.unwrap().unwrap(), 1);
    bus.publish(2);
    assert_eq!(stream.next().await.unwrap().unwrap(), 2);
    bus.close().unwrap();
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn strict_stream_close_discards_a_latched_overflow() {
    let bus = EventBus::new();
    let mut stream = bus.strict_stream(cap(1));
    bus.publish(1);
    bus.publish(2);
    stream.close();
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn streams_created_after_close_are_already_ended() {
    let bus = EventBus::<u8>::new();
    bus.close().unwrap();
    let mut plain = bus.stream();
    let mut bounded = bus.bounded_stream(cap(1), DropPolicy::DropOldest);
    let mut strict = bus.strict_stream(cap(1));
    assert_eq!(plain.next().await, None);
    assert_eq!(bounded.next().await, None);
    assert!(strict.next().await.is_none());
    assert_eq!(bus.subscription_count(), 0);
}

#[tokio::test]
async fn streams_are_send_and_usable_across_tasks() {
    fn assert_send<T: Send>(_: &T) {}
    let bus = EventBus::new();
    let stream = bus.stream();
    assert_send(&stream);
    assert_send(&bus.strict_stream(cap(1)));
    let handle = tokio::spawn(async move { stream.take(3).collect::<Vec<_>>().await });
    for n in 0..3 {
        bus.publish(n);
        tokio::task::yield_now().await;
    }
    assert_eq!(timeout(WAIT, handle).await.unwrap().unwrap(), [0, 1, 2]);
}

mod std_only {
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use pawells_events::EventBus;

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn poll_once<F: Future + Unpin>(future: &mut F, waker: &Waker) -> Poll<F::Output> {
        std::pin::Pin::new(future).poll(&mut Context::from_waker(waker))
    }

    #[test]
    fn items_come_in_order_and_empty_try_next_is_none() {
        let bus = EventBus::new();
        let mut stream = bus.stream();
        assert_eq!(stream.try_next(), None);
        assert!(!stream.is_ended());
        bus.publish(1);
        bus.publish(2);
        bus.publish(3);
        assert_eq!(stream.try_next(), Some(1));
        assert_eq!(stream.drain(), [2, 3]);
        assert_eq!(stream.try_next(), None);
        assert!(stream.drain().is_empty());
    }

    #[test]
    fn strict_overflow_follows_the_queued_items() {
        let bus = EventBus::new();
        let mut stream = bus.strict_stream(NonZeroUsize::new(2).unwrap());
        for n in 1..=3 {
            bus.publish(n);
        }
        assert_eq!(stream.try_next().unwrap().unwrap(), 1);
        assert!(!stream.is_ended());
        let rest = stream.drain();
        assert_eq!(rest.len(), 2);
        assert_eq!(rest[0].as_ref().unwrap(), &2);
        assert_eq!(rest[1].as_ref().unwrap_err().capacity, 2);
        assert!(stream.is_ended());
        assert!(stream.try_next().is_none());
        assert!(stream.drain().is_empty());
    }

    #[test]
    fn drain_of_a_closed_bus_takes_the_queue_and_ends_the_stream() {
        let bus = EventBus::new();
        let mut stream = bus.stream();
        let mut strict = bus.strict_stream(NonZeroUsize::new(8).unwrap());
        for n in 1..=3 {
            bus.publish(n);
        }
        bus.close().unwrap();
        assert!(!stream.is_ended() && !strict.is_ended());
        assert_eq!(stream.drain(), [1, 2, 3]);
        assert!(stream.is_ended());
        let items: Vec<_> = strict.drain().into_iter().map(Result::unwrap).collect();
        assert_eq!(items, [1, 2, 3]);
        assert!(strict.is_ended());
        assert!(stream.drain().is_empty() && strict.drain().is_empty());
    }

    #[test]
    fn drain_keeps_the_waker_of_a_pending_consumer() {
        let bus = EventBus::new();
        let mut stream = bus.stream();
        let counter = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        assert!(
            futures_core::Stream::poll_next(
                std::pin::Pin::new(&mut stream),
                &mut Context::from_waker(&waker)
            )
            .is_pending()
        );
        assert!(stream.drain().is_empty());
        bus.publish(1);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn empty_try_next_keeps_the_waker_of_a_pending_consumer() {
        let bus = EventBus::new();
        let mut stream = bus.stream();
        let mut strict = bus.strict_stream(NonZeroUsize::new(4).unwrap());
        let counter = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        {
            let mut next = pin!(stream.next());
            assert_eq!(poll_once(&mut next, &waker), Poll::Pending);
            let mut next = pin!(strict.next());
            assert!(poll_once(&mut next, &waker).is_pending());
        }
        assert_eq!(stream.try_next(), None);
        assert!(strict.try_next().is_none());
        bus.publish(1);
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn is_ended_after_bus_close_and_after_close() {
        let bus = EventBus::new();
        let mut closed_by_bus = bus.stream();
        let mut closed_by_stream = bus.strict_stream(NonZeroUsize::new(4).unwrap());
        bus.publish(7);
        bus.close().unwrap();
        // The queued event is still delivered before the end.
        assert!(!closed_by_bus.is_ended());
        assert_eq!(closed_by_bus.try_next(), Some(7));
        assert!(closed_by_bus.is_ended());
        closed_by_stream.close();
        assert!(closed_by_stream.is_ended());
        assert!(closed_by_stream.try_next().is_none());

        let bus = EventBus::new();
        let mut stream = bus.stream();
        bus.publish(1);
        stream.close();
        assert!(stream.is_ended());
        assert_eq!(stream.try_next(), None);
    }

    #[test]
    fn next_waits_and_is_woken_by_a_publish() {
        let bus = EventBus::new();
        let mut stream = bus.stream();
        let counter = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        {
            let mut next = pin!(stream.next());
            assert_eq!(poll_once(&mut next, &waker), Poll::Pending);
            bus.publish("wake");
            assert_eq!(counter.0.load(Ordering::SeqCst), 1);
            assert_eq!(poll_once(&mut next, &waker), Poll::Ready(Some("wake")));
        }
        bus.close().unwrap();
        let mut next = pin!(stream.next());
        assert_eq!(poll_once(&mut next, &waker), Poll::Ready(None));
    }

    #[test]
    fn strict_next_yields_the_overflow_then_ends() {
        let bus = EventBus::new();
        let mut stream = bus.strict_stream(NonZeroUsize::new(1).unwrap());
        bus.publish(1);
        bus.publish(2);
        let waker = Waker::noop();
        {
            let mut next = pin!(stream.next());
            assert_eq!(poll_once(&mut next, waker), Poll::Ready(Some(Ok(1))));
        }
        {
            let mut next = pin!(stream.next());
            let Poll::Ready(Some(Err(overflow))) = poll_once(&mut next, waker) else {
                panic!("expected the overflow error");
            };
            assert_eq!(overflow.capacity, 1);
        }
        let mut next = pin!(stream.next());
        assert_eq!(poll_once(&mut next, waker), Poll::Ready(None));
    }
}

/// Compile-time thread-safety guarantees of the public handle types.
const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    let _ = assert_send_sync::<EventBus<u32>>;
    let _ = assert_send_sync::<pawells_events::Subscription>;
    let _ = assert_send_sync::<EventFilter<u32>>;
    let _ = assert_send::<pawells_events::EventStream<u32>>;
    let _ = assert_send::<pawells_events::StrictEventStream<u32>>;
};
