//! Per-key batching.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_core::stream::FusedStream;

use super::POLL_BUDGET;

/// The most capacity a new group reserves up front (it holds at most `flush_size` items).
const GROUP_PREALLOC: usize = 16;
/// The arrival index is compacted when it holds more than twice this many entries, or twice
/// the pending groups if that is more.
const ORDER_SLACK: usize = 8;

struct Group<T> {
    /// Arrival rank of the group's first item; orders the groups flushed at the end.
    rank: u64,
    items: Vec<T>,
}

/// A stream of `(key, items)` batches, created by
/// [`group_by_key`](crate::EventStreamExt::group_by_key).
///
/// A group is yielded as soon as it holds `flush_size` items. When the source ends, the
/// remaining non-empty groups follow in the order their first item arrived.
///
/// Memory is bounded: a group never holds more than `flush_size` items, and at most
/// [`max_groups`](Self::max_groups) groups (default
/// [`DEFAULT_MAX_GROUPS`](Self::DEFAULT_MAX_GROUPS)) accumulate at once. An item with a new key
/// that finds the limit reached evicts the oldest pending group (the one whose first item
/// arrived earliest), which is yielded early as a partial batch. The groups are indexed in
/// arrival order, so finding the oldest one is O(1) amortized; the index keeps a clone of each
/// group's key, so keys are [`Clone`], and it stays within about twice the pending groups.
///
/// It is a [`Stream`] when the source, its items, the key type and the key function are
/// [`Unpin`] and the key is [`Hash`] + [`Eq`] + [`Clone`].
///
/// # Examples
///
/// ```
/// use std::num::NonZeroUsize;
/// use pawells_events::EventStreamExt;
/// use futures_util::{stream, StreamExt};
///
/// # futures_util::FutureExt::now_or_never(async {
/// let mut groups = stream::iter([1, 2, 3, 4, 5])
///     .group_by_key(|n| n % 2, NonZeroUsize::new(2).unwrap());
///
/// assert_eq!(groups.next().await, Some((1, vec![1, 3])));
/// assert_eq!(groups.next().await, Some((0, vec![2, 4])));
/// assert_eq!(groups.next().await, Some((1, vec![5])));
/// assert_eq!(groups.next().await, None);
/// # });
/// ```
#[must_use = "streams do nothing unless polled"]
pub struct GroupByKey<S: Stream, K, F> {
    source: S,
    key_fn: F,
    flush_size: usize,
    max_groups: usize,
    next_rank: u64,
    groups: HashMap<K, Group<S::Item>>,
    /// `(rank, key)` of every group created, in arrival (rank) order. An entry is stale once
    /// its group was flushed or evicted (the key is gone, or maps to a group of another rank);
    /// stale entries are skipped and compacted away.
    order: VecDeque<(u64, K)>,
    /// Set once the source has ended: the groups still to hand out.
    draining: Option<std::vec::IntoIter<(K, Vec<S::Item>)>>,
}

impl<S: Stream, K, F> GroupByKey<S, K, F> {
    /// The default limit on groups accumulating at once.
    pub const DEFAULT_MAX_GROUPS: usize = 1024;

    pub(crate) fn new(source: S, key_fn: F, flush_size: NonZeroUsize) -> Self {
        Self {
            source,
            key_fn,
            flush_size: flush_size.get(),
            max_groups: Self::DEFAULT_MAX_GROUPS,
            next_rank: 0,
            groups: HashMap::new(),
            order: VecDeque::new(),
            draining: None,
        }
    }

    /// Sets how many groups may accumulate at once. When an item with a new key arrives and
    /// `max_groups` groups are pending, the oldest pending group is yielded early as a partial
    /// batch to make room.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use pawells_events::EventStreamExt;
    /// use futures_util::{stream, StreamExt};
    ///
    /// # futures_util::FutureExt::now_or_never(async {
    /// let batches: Vec<_> = stream::iter(["a1", "b1", "c1", "a2"])
    ///     .group_by_key(|item| item.chars().next(), NonZeroUsize::new(2).unwrap())
    ///     .max_groups(NonZeroUsize::new(2).unwrap())
    ///     .collect()
    ///     .await;
    ///
    /// assert_eq!(
    ///     batches,
    ///     [
    ///         (Some('a'), vec!["a1"]), // evicted early by `c1`
    ///         (Some('b'), vec!["b1"]), // end of stream: remaining groups, first-seen order
    ///         (Some('c'), vec!["c1"]),
    ///         (Some('a'), vec!["a2"]),
    ///     ]
    /// );
    /// # });
    /// ```
    pub fn max_groups(mut self, max_groups: NonZeroUsize) -> Self {
        self.max_groups = max_groups.get();
        self
    }

    /// The number of groups currently accumulating.
    #[must_use]
    pub fn pending_groups(&self) -> usize {
        self.groups.len()
    }
}

impl<S: Stream, K: Hash + Eq, F> GroupByKey<S, K, F> {
    /// Removes and returns the group `key` maps to if it still has `rank`, the rank an index
    /// entry recorded; `None` for a stale entry.
    fn take_ranked(
        groups: &mut HashMap<K, Group<S::Item>>,
        rank: u64,
        key: K,
    ) -> Option<(K, Vec<S::Item>)> {
        match groups.entry(key) {
            Entry::Occupied(occupied) if occupied.get().rank == rank => {
                let (key, group) = occupied.remove_entry();
                Some((key, group.items))
            }
            _ => None,
        }
    }

    /// Removes the group whose first item arrived earliest: pops index entries from the
    /// front, skipping stale ones. O(1) amortized, as each entry is popped once.
    fn evict_oldest(&mut self) -> Option<(K, Vec<S::Item>)> {
        while let Some((rank, key)) = self.order.pop_front() {
            if let Some(evicted) = Self::take_ranked(&mut self.groups, rank, key) {
                return Some(evicted);
            }
        }
        None
    }

    /// Drops the stale index entries once they outnumber the live ones, so the index holds
    /// at most about twice the pending groups. Amortized O(1) per created group.
    fn compact_order(&mut self) {
        if self.order.len() > 2 * self.groups.len().max(ORDER_SLACK) {
            let groups = &self.groups;
            self.order
                .retain(|(rank, key)| groups.get(key).is_some_and(|group| group.rank == *rank));
        }
    }

    /// The groups left when the source ends, in arrival order: one pass over the index.
    fn take_remaining(&mut self) -> Vec<(K, Vec<S::Item>)> {
        let mut rest = Vec::with_capacity(self.groups.len());
        for (rank, key) in std::mem::take(&mut self.order) {
            rest.extend(Self::take_ranked(&mut self.groups, rank, key));
        }
        if !self.groups.is_empty() {
            // Not reached (every pending group has a live index entry); kept so that no
            // group is ever lost. Sorted, so the order never depends on the map's iteration.
            let mut unindexed: Vec<_> = std::mem::take(&mut self.groups).into_iter().collect();
            unindexed.sort_unstable_by_key(|(_, group)| group.rank);
            rest.extend(unindexed.into_iter().map(|(key, group)| (key, group.items)));
        }
        rest
    }
}

impl<S, K, F> Stream for GroupByKey<S, K, F>
where
    S: Stream + Unpin,
    S::Item: Unpin,
    K: Hash + Eq + Clone + Unpin,
    F: FnMut(&S::Item) -> K + Unpin,
{
    type Item = (K, Vec<S::Item>);

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if let Some(draining) = &mut this.draining {
            return Poll::Ready(draining.next());
        }

        for _ in 0..POLL_BUDGET {
            match Pin::new(&mut this.source).poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    let key = (this.key_fn)(&item);
                    let full = this.groups.len() >= this.max_groups;
                    match this.groups.entry(key) {
                        Entry::Occupied(mut occupied) => {
                            let group = occupied.get_mut();
                            group.items.push(item);
                            if group.items.len() >= this.flush_size {
                                let (key, group) = occupied.remove_entry();
                                return Poll::Ready(Some((key, group.items)));
                            }
                        }
                        Entry::Vacant(vacant) if this.flush_size == 1 => {
                            return Poll::Ready(Some((vacant.into_key(), vec![item])));
                        }
                        Entry::Vacant(vacant) => {
                            let rank = this.next_rank;
                            // 2^64 groups cannot be reached in practice; saturating keeps the
                            // ranks monotonic (the index keeps arrival order regardless).
                            this.next_rank = rank.saturating_add(1);
                            let mut items = Vec::with_capacity(this.flush_size.min(GROUP_PREALLOC));
                            items.push(item);
                            let group = Group { rank, items };
                            if !full {
                                this.order.push_back((rank, vacant.key().clone()));
                                vacant.insert(group);
                                this.compact_order();
                            } else {
                                let key = vacant.into_key();
                                // Evicted before the new group is indexed and inserted.
                                let evicted = this.evict_oldest();
                                this.order.push_back((rank, key.clone()));
                                this.groups.insert(key, group);
                                this.compact_order();
                                if evicted.is_some() {
                                    return Poll::Ready(evicted);
                                }
                            }
                        }
                    }
                }
                Poll::Ready(None) => {
                    let mut draining = this.take_remaining().into_iter();
                    let first = draining.next();
                    this.draining = Some(draining);
                    return Poll::Ready(first);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        // The source keeps producing: let other tasks run, then continue.
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<S, K, F> FusedStream for GroupByKey<S, K, F>
where
    S: Stream + Unpin,
    S::Item: Unpin,
    K: Hash + Eq + Clone + Unpin,
    F: FnMut(&S::Item) -> K + Unpin,
{
    fn is_terminated(&self) -> bool {
        self.draining
            .as_ref()
            .is_some_and(|draining| draining.len() == 0)
    }
}

impl<S: Stream, K, F> fmt::Debug for GroupByKey<S, K, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupByKey")
            .field("flush_size", &self.flush_size)
            .field("max_groups", &self.max_groups)
            .field("pending_groups", &self.groups.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventStreamExt;
    use futures_util::{StreamExt, stream};

    fn size(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    async fn collect(items: &[&'static str], flush: usize) -> Vec<(char, Vec<&'static str>)> {
        stream::iter(items.to_vec())
            .group_by_key(|item| item.chars().next().unwrap_or(' '), size(flush))
            .collect()
            .await
    }

    #[tokio::test]
    async fn groups_flush_independently_when_they_reach_the_size() {
        let out = collect(&["a1", "b1", "a2", "b2", "a3"], 2).await;
        assert_eq!(
            out,
            [
                ('a', vec!["a1", "a2"]),
                ('b', vec!["b1", "b2"]),
                ('a', vec!["a3"]),
            ]
        );
    }

    #[tokio::test]
    async fn remaining_groups_flush_at_the_end_in_first_seen_order() {
        let out = collect(&["c1", "a1", "b1", "a2"], 5).await;
        assert_eq!(
            out,
            [
                ('c', vec!["c1"]),
                ('a', vec!["a1", "a2"]),
                ('b', vec!["b1"]),
            ]
        );
    }

    #[tokio::test]
    async fn a_flushed_key_is_ranked_by_its_new_group() {
        let out = collect(&["a1", "a2", "b1", "a3"], 2).await;
        assert_eq!(
            out,
            [
                ('a', vec!["a1", "a2"]),
                ('b', vec!["b1"]),
                ('a', vec!["a3"]),
            ]
        );
    }

    #[tokio::test]
    async fn flush_size_one_yields_every_item() {
        let out = collect(&["a1", "b1", "a2"], 1).await;
        assert_eq!(
            out,
            [('a', vec!["a1"]), ('b', vec!["b1"]), ('a', vec!["a2"])]
        );
    }

    #[tokio::test]
    async fn an_empty_source_yields_nothing() {
        assert!(collect(&[], 3).await.is_empty());
    }

    #[tokio::test]
    async fn unequal_distribution_across_groups() {
        let out = collect(&["a1", "a2", "a3", "b1", "a4", "c1"], 2).await;
        assert_eq!(
            out,
            [
                ('a', vec!["a1", "a2"]),
                ('a', vec!["a3", "a4"]),
                ('b', vec!["b1"]),
                ('c', vec!["c1"]),
            ]
        );
    }

    #[tokio::test]
    async fn is_fused_after_the_last_group() {
        let mut groups = stream::iter([1]).group_by_key(|n| *n, size(2));
        assert!(!groups.is_terminated());
        assert_eq!(groups.next().await, Some((1, vec![1])));
        assert!(groups.is_terminated());
        assert_eq!(groups.next().await, None);
    }

    #[tokio::test]
    async fn a_new_key_at_the_group_limit_evicts_the_oldest_group() {
        let out: Vec<_> = stream::iter(["a1", "b1", "a2", "c1", "b2", "d1"])
            .group_by_key(|item| item.chars().next().unwrap_or(' '), size(3))
            .max_groups(size(2))
            .collect()
            .await;
        assert_eq!(
            out,
            [
                ('a', vec!["a1", "a2"]), // evicted by c1
                ('b', vec!["b1", "b2"]), // evicted by d1
                ('c', vec!["c1"]),
                ('d', vec!["d1"]),
            ]
        );
    }

    #[tokio::test]
    async fn distinct_keys_never_exceed_the_group_limit() {
        let mut groups = stream::iter(0..10_000_u32)
            .group_by_key(|n| *n, size(2))
            .max_groups(size(16));
        let mut yielded = 0;
        while let Some((key, items)) = groups.next().await {
            assert!(groups.pending_groups() <= 16);
            assert_eq!(items, [key]);
            yielded += 1;
        }
        assert_eq!(yielded, 10_000);
    }

    #[tokio::test]
    async fn the_default_group_limit_applies() {
        type Groups = GroupByKey<stream::Iter<std::ops::Range<usize>>, usize, fn(&usize) -> usize>;
        let limit = Groups::DEFAULT_MAX_GROUPS;
        let mut groups = stream::iter(0..limit + 1).group_by_key(|n| *n, size(2));
        // The item with a new key past the limit evicts the oldest group (key 0).
        assert_eq!(groups.next().await, Some((0, vec![0])));
        assert_eq!(groups.pending_groups(), limit);
    }

    fn first_char(item: &&'static str) -> char {
        item.chars().next().unwrap_or(' ')
    }

    #[tokio::test]
    async fn eviction_skips_groups_flushed_in_between() {
        // `a` flushes (stale index entry), `b` is then the oldest pending group.
        let out: Vec<_> = stream::iter(["a1", "b1", "a2", "c1", "d1", "e1"])
            .group_by_key(first_char, size(2))
            .max_groups(size(3))
            .collect()
            .await;
        assert_eq!(
            out,
            [
                ('a', vec!["a1", "a2"]), // flushed at its size
                ('b', vec!["b1"]),       // evicted by e1
                ('c', vec!["c1"]),
                ('d', vec!["d1"]),
                ('e', vec!["e1"]),
            ]
        );
    }

    #[tokio::test]
    async fn a_recreated_key_is_evicted_by_its_new_rank_not_its_stale_entry() {
        // `a` flushes and is recreated after `b`: the stale front entry for the first `a`
        // must not evict the new `a` group ahead of `b`.
        let out: Vec<_> = stream::iter(["a1", "a2", "b1", "a3", "c1", "d1"])
            .group_by_key(first_char, size(2))
            .max_groups(size(2))
            .collect()
            .await;
        assert_eq!(
            out,
            [
                ('a', vec!["a1", "a2"]),
                ('b', vec!["b1"]), // evicted by c1: older than the recreated `a`
                ('a', vec!["a3"]), // evicted by d1
                ('c', vec!["c1"]),
                ('d', vec!["d1"]),
            ]
        );
    }

    #[tokio::test]
    async fn many_evictions_keep_arrival_order() {
        // Keys cycle through 0..40 with a cap of 8: every new key evicts the oldest group,
        // which is always the key seen 8 items earlier.
        let mut groups = stream::iter(0..4_000_u32)
            .group_by_key(|n| n % 40, size(3))
            .max_groups(size(8));
        let mut expected = 0_u32;
        while let Some((key, items)) = groups.next().await {
            assert_eq!(key, expected % 40);
            assert_eq!(items, [expected]);
            expected += 1;
        }
        assert_eq!(expected, 4_000);
    }

    #[tokio::test]
    async fn the_arrival_index_stays_bounded_while_groups_flush() {
        // A single key flushing at size 2 leaves one stale index entry per group.
        let mut groups = stream::iter(0..10_000_u32)
            .group_by_key(|_| 0_u8, size(2))
            .max_groups(size(4));
        while let Some((_, items)) = groups.next().await {
            assert!(!items.is_empty());
            assert!(
                groups.order.len() <= 2 * ORDER_SLACK + 1,
                "{}",
                groups.order.len()
            );
        }

        // Many keys at the cap: the index stays within about twice the cap.
        let mut groups = stream::iter(0..10_000_u32)
            .group_by_key(|n| n % 97, size(5))
            .max_groups(size(32));
        while groups.next().await.is_some() {
            assert!(groups.order.len() <= 2 * 32 + 1, "{}", groups.order.len());
        }
    }

    #[test]
    fn debug_reports_the_pending_groups() {
        let groups = stream::iter([1]).group_by_key(|n| *n, size(2));
        assert!(format!("{groups:?}").contains("pending_groups"));
        assert_eq!(groups.pending_groups(), 0);
    }

    #[test]
    fn a_poll_stops_after_the_budget_and_wakes_itself_once() {
        use futures_util::FutureExt;

        let (counter, waker) = crate::operators::wake_counter::counting_waker();
        let mut cx = Context::from_waker(&waker);
        // One key that never fills its group: no flush and no eviction ends the poll early.
        let mut groups = stream::iter(0..200_u32).group_by_key(|_| (), size(1000));

        assert!(Pin::new(&mut groups).poll_next(&mut cx).is_pending());
        assert_eq!(counter.wakes(), 1);
        // Exactly one budget was read into the single group; 72 items are left.
        assert_eq!(groups.pending_groups(), 1);
        let grouped = groups.groups.get(&()).map(|group| group.items.clone());
        assert_eq!(grouped, Some((0..128).collect::<Vec<_>>()));
        let rest: Vec<u32> = (&mut groups.source).collect().now_or_never().unwrap();
        assert_eq!(rest, (128..200).collect::<Vec<_>>());
    }
}
