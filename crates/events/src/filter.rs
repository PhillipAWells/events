//! Composable event predicates.

use std::fmt;
use std::ops::Not;
use std::sync::Arc;

/// A cheap-to-clone, thread-safe predicate over events of type `E`.
///
/// Filters select which events a subscription or stream receives. They compose with
/// [`and`](Self::and), [`or`](Self::or) and [`not`](Self::not); matching on event fields is
/// plain Rust inside the closure, so there is no separate criteria language.
///
/// # Examples
///
/// ```
/// use pawells_events::EventFilter;
///
/// let even = EventFilter::new(|n: &u32| n % 2 == 0);
/// let big = EventFilter::new(|n: &u32| *n > 10);
/// let both = even.clone().and(big);
///
/// assert!(both.matches(&12));
/// assert!(!both.matches(&4));
/// assert!(even.not().matches(&3));
/// ```
pub struct EventFilter<E> {
    predicate: Arc<dyn Fn(&E) -> bool + Send + Sync>,
}

impl<E> Clone for EventFilter<E> {
    fn clone(&self) -> Self {
        Self {
            predicate: Arc::clone(&self.predicate),
        }
    }
}

impl<E> fmt::Debug for EventFilter<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventFilter").finish_non_exhaustive()
    }
}

impl<E: 'static> EventFilter<E> {
    /// Wraps a predicate.
    pub fn new<F>(predicate: F) -> Self
    where
        F: Fn(&E) -> bool + Send + Sync + 'static,
    {
        Self {
            predicate: Arc::new(predicate),
        }
    }

    /// A filter that matches every event.
    #[must_use]
    pub fn always() -> Self {
        Self::new(|_| true)
    }

    /// A filter that matches no event.
    #[must_use]
    pub fn never() -> Self {
        Self::new(|_| false)
    }

    /// Whether `event` passes the filter.
    #[must_use]
    pub fn matches(&self, event: &E) -> bool {
        (self.predicate)(event)
    }

    /// A filter that matches when both `self` and `other` match. `other` is not evaluated
    /// when `self` does not match.
    #[must_use]
    pub fn and(self, other: Self) -> Self {
        Self::new(move |event| self.matches(event) && other.matches(event))
    }

    /// A filter that matches when either `self` or `other` matches. `other` is not evaluated
    /// when `self` matches.
    #[must_use]
    pub fn or(self, other: Self) -> Self {
        Self::new(move |event| self.matches(event) || other.matches(event))
    }

    /// A filter that matches exactly when `self` does not.
    #[must_use]
    #[expect(
        clippy::should_implement_trait,
        reason = "`Not` is implemented on top of this method; the inherent form chains without importing the trait"
    )]
    pub fn not(self) -> Self {
        Self::new(move |event| !self.matches(event))
    }
}

impl<E: 'static> Not for EventFilter<E> {
    type Output = Self;

    fn not(self) -> Self {
        EventFilter::not(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn even() -> EventFilter<u32> {
        EventFilter::new(|n| n % 2 == 0)
    }

    #[test]
    fn always_and_never() {
        assert!(EventFilter::<u32>::always().matches(&1));
        assert!(!EventFilter::<u32>::never().matches(&1));
    }

    #[test]
    fn and_or_not_compose() {
        let small = EventFilter::new(|n: &u32| *n < 10);
        assert!(even().and(small.clone()).matches(&4));
        assert!(!even().and(small.clone()).matches(&12));
        assert!(even().or(small.clone()).matches(&3));
        assert!(!even().or(small).matches(&13));
        assert!(even().not().matches(&3));
        assert!((!even()).matches(&3));
    }

    #[test]
    fn and_or_short_circuit() {
        let probe = EventFilter::new(|_: &u32| -> bool { panic!("must not be evaluated") });
        assert!(!EventFilter::<u32>::never().and(probe.clone()).matches(&1));
        assert!(EventFilter::<u32>::always().or(probe).matches(&1));
    }

    #[test]
    fn clones_share_the_predicate() {
        let filter = even();
        let copy = filter.clone();
        assert!(filter.matches(&2) && copy.matches(&2));
    }
}
