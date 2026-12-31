//! Subscription handles.

use std::fmt;
use std::sync::Weak;

/// The registry a [`Registration`] points back to (implemented by the bus).
pub(crate) trait Owner: Send + Sync {
    /// Removes the entry; `true` if it was present.
    fn remove(&self, id: u64) -> bool;
    /// Whether the entry is still registered.
    fn contains(&self, id: u64) -> bool;
}

/// A weak link to one registry entry. Removes the entry on drop; the link does not keep the
/// bus alive.
pub(crate) struct Registration {
    id: u64,
    owner: Option<Weak<dyn Owner>>,
}

impl Registration {
    pub(crate) fn new(id: u64, owner: Weak<dyn Owner>) -> Self {
        Self {
            id,
            owner: Some(owner),
        }
    }

    /// A registration that points at nothing (the bus was already closed).
    pub(crate) fn inert() -> Self {
        Self { id: 0, owner: None }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.owner
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|owner| owner.contains(self.id))
    }

    /// Removes the entry. Idempotent; `true` only for the call that removed it.
    pub(crate) fn release(&mut self) -> bool {
        match self.owner.take().and_then(|owner| owner.upgrade()) {
            Some(owner) => owner.remove(self.id),
            None => false,
        }
    }

    /// Forgets the link without removing the entry.
    pub(crate) fn disarm(&mut self) {
        self.owner = None;
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.release();
    }
}

/// A callback subscription on an [`EventBus`](crate::EventBus).
///
/// Dropping the guard unsubscribes the callback. Use [`forget`](Self::forget) to keep it
/// registered for the lifetime of the bus. Unsubscribing twice, or after the bus closed, is a
/// harmless no-op.
///
/// # Examples
///
/// ```
/// use pawells_events::EventBus;
///
/// let bus = EventBus::<u32>::new();
/// let subscription = bus.subscribe(|_| Ok(()));
/// assert!(subscription.is_active());
/// assert_eq!(bus.subscription_count(), 1);
///
/// subscription.unsubscribe();
/// assert_eq!(bus.subscription_count(), 0);
/// ```
#[must_use = "dropping a Subscription unsubscribes it; call `forget()` to keep the callback registered"]
pub struct Subscription {
    registration: Registration,
}

impl Subscription {
    pub(crate) fn new(registration: Registration) -> Self {
        Self { registration }
    }

    /// Whether the callback is still registered. `false` after unsubscribing, after the bus
    /// closed, or when the subscription was created on a closed bus.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.registration.is_active()
    }

    /// Removes the callback now. Events already being delivered by a concurrent `publish`
    /// may still reach it.
    pub fn unsubscribe(mut self) {
        self.registration.release();
    }

    /// Leaves the callback registered until the bus closes or is dropped.
    pub fn forget(mut self) {
        self.registration.disarm();
    }
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("active", &self.is_active())
            .finish()
    }
}
