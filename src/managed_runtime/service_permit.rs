// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Runtime-local bounded admission for worker and provider requests.

use std::sync::Arc;

use qubit_atomic::Atomic;

/// Releases one runtime admission slot when the request's real users finish.
pub(super) struct ServicePermit {
    /// Shared active request count decremented when the permit is dropped.
    active: Arc<Atomic<usize>>,
}

impl ServicePermit {
    /// Attempts to acquire one slot from the bounded runtime counter.
    ///
    /// # Parameters
    ///
    /// * `active` - Shared count of currently held slots.
    /// * `capacity` - Maximum number of concurrent requests.
    ///
    /// # Returns
    ///
    /// A permit when a slot is available, or `None` when the limit is reached.
    pub(super) fn try_acquire(active: &Arc<Atomic<usize>>, capacity: usize) -> Option<Self> {
        active.try_fetch_inc_up_to(capacity).ok()?;
        Some(Self {
            active: Arc::clone(active),
        })
    }
}

impl Drop for ServicePermit {
    /// Releases this request's runtime-local capacity slot.
    fn drop(&mut self) {
        let _ = self.active.fetch_sub(1);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use qubit_atomic::Atomic;

    use super::ServicePermit;

    #[test]
    fn test_bounded_permit_rejects_full_counter_and_reuses_released_slot() {
        let active = Arc::new(Atomic::new(usize::MAX - 1));
        let permit = ServicePermit::try_acquire(&active, usize::MAX).unwrap();
        assert_eq!(active.load(), usize::MAX);
        assert!(ServicePermit::try_acquire(&active, usize::MAX).is_none());
        assert_eq!(active.load(), usize::MAX);
        drop(permit);
        assert_eq!(active.load(), usize::MAX - 1);
        assert!(ServicePermit::try_acquire(&active, usize::MAX).is_some());
    }
}
