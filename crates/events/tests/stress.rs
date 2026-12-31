//! Concurrent publishers against several streams: no lost events, no lost wakeups.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use pawells_events::{DropPolicy, EventBus};
use tokio::time::timeout;

const PUBLISHERS: u64 = 4;
const PER_PUBLISHER: u64 = 2_500;
const TOTAL: u64 = PUBLISHERS * PER_PUBLISHER;

/// Joins a publisher thread on tokio's blocking pool, so no runtime worker is blocked while
/// the stream consumers run.
async fn join(handle: thread::JoinHandle<()>) {
    tokio::task::spawn_blocking(move || handle.join())
        .await
        .unwrap()
        .unwrap();
}

async fn publish_concurrently(bus: &EventBus<u64>) {
    let handles: Vec<_> = (0..PUBLISHERS)
        .map(|publisher| {
            let bus = bus.clone();
            thread::spawn(move || {
                for i in 0..PER_PUBLISHER {
                    bus.publish(publisher * PER_PUBLISHER + i);
                }
            })
        })
        .collect();
    for handle in handles {
        join(handle).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unbounded_streams_receive_every_event_exactly_once() {
    let bus = EventBus::<u64>::new();
    let consumers: Vec<_> = (0..3)
        .map(|_| {
            let mut stream = bus.unbounded_stream();
            tokio::spawn(async move {
                let mut seen = vec![false; TOTAL as usize];
                let mut count = 0u64;
                while let Some(value) = stream.next().await {
                    assert!(!seen[value as usize], "event {value} delivered twice");
                    seen[value as usize] = true;
                    count += 1;
                }
                count
            })
        })
        .collect();

    publish_concurrently(&bus).await;
    bus.close().unwrap();

    for consumer in consumers {
        let count = timeout(Duration::from_secs(30), consumer)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, TOTAL);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_streams_account_for_every_event() {
    let bus = EventBus::<u64>::new();
    let capacity = NonZeroUsize::new(16).unwrap();
    let consumers: Vec<_> = [DropPolicy::DropOldest, DropPolicy::DropNewest]
        .into_iter()
        .map(|policy| {
            let mut stream = bus.bounded_stream(capacity, policy);
            tokio::spawn(async move {
                let mut delivered = 0u64;
                while stream.next().await.is_some() {
                    delivered += 1;
                    tokio::task::yield_now().await;
                }
                (delivered, stream.dropped())
            })
        })
        .collect();

    publish_concurrently(&bus).await;
    bus.close().unwrap();

    for consumer in consumers {
        let (delivered, dropped) = timeout(Duration::from_secs(30), consumer)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivered + dropped, TOTAL);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callbacks_and_streams_see_the_same_publishes() {
    let bus = EventBus::<u64>::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let _subscription = bus.subscribe(move |_| {
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(())
    });
    let mut stream = bus.unbounded_stream();
    let consumer = tokio::spawn(async move {
        let mut count = 0u64;
        while stream.next().await.is_some() {
            count += 1;
        }
        count
    });

    publish_concurrently(&bus).await;
    bus.close().unwrap();

    assert_eq!(calls.load(Ordering::Relaxed) as u64, TOTAL);
    let count = timeout(Duration::from_secs(30), consumer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, TOTAL);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribe_and_unsubscribe_while_publishing_is_safe() {
    let bus = EventBus::<u64>::new();
    let churn = {
        let bus = bus.clone();
        thread::spawn(move || {
            for _ in 0..2_000 {
                let subscription = bus.subscribe(|_| Ok(()));
                let stream = bus.stream();
                drop(stream);
                subscription.unsubscribe();
            }
        })
    };
    publish_concurrently(&bus).await;
    join(churn).await;
    assert_eq!(bus.subscription_count(), 0);
}
