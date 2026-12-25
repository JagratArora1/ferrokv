//! Bounds queues by the memory their items hold, not only by their number.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Granularity of accounting. An item always costs at least one unit, so a
/// budget also bounds the number of items.
const UNIT: usize = 1024;

/// A share of a [`Budget`], returned when dropped.
pub(super) type Permit = OwnedSemaphorePermit;

/// A limit on bytes held by queued items.
#[derive(Debug, Clone)]
pub(super) struct Budget {
    units: Arc<Semaphore>,
    total: u32,
}

impl Budget {
    pub fn new(bytes: usize) -> Self {
        let total = u32::try_from(bytes / UNIT).unwrap_or(u32::MAX).max(1);
        Self {
            units: Arc::new(Semaphore::new(total as usize)),
            total,
        }
    }

    /// The cost of `items` items with `bytes` bytes altogether. Something
    /// larger than the whole budget is let through when nothing else is
    /// queued.
    fn cost(&self, bytes: usize, items: usize) -> u32 {
        let units = bytes.div_ceil(UNIT).max(items).max(1);
        u32::try_from(units).unwrap_or(u32::MAX).min(self.total)
    }

    /// Takes a share, or returns `None` if too much is queued already.
    pub fn try_take(&self, bytes: usize, items: usize) -> Option<Permit> {
        Arc::clone(&self.units)
            .try_acquire_many_owned(self.cost(bytes, items))
            .ok()
    }

    /// Waits for a share. `None` only if the budget was closed, which never
    /// happens.
    pub async fn take(&self, bytes: usize) -> Option<Permit> {
        Arc::clone(&self.units)
            .acquire_many_owned(self.cost(bytes, 1))
            .await
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shares_are_limited_and_returned() {
        let budget = Budget::new(10 * UNIT);
        let half = budget.try_take(5 * UNIT, 1).unwrap();
        assert!(budget.try_take(6 * UNIT, 1).is_none());
        // Many tiny items cost as much as a few large ones.
        assert!(budget.try_take(0, 6).is_none());
        let rest = budget.try_take(4 * UNIT + 1, 1).unwrap();
        assert!(budget.try_take(0, 0).is_none());
        drop((half, rest));
        // Larger than the budget: allowed, but only alone.
        let all = budget.try_take(100 * UNIT, 1).unwrap();
        assert!(budget.try_take(1, 1).is_none());
        drop(all);
        assert!(budget.try_take(1, 1).is_some());
    }
}
