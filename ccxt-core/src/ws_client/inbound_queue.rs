//! Bounded queue used between the physical WebSocket reader and its single consumer.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use tokio::sync::Notify;

use super::BackpressureStrategy;

/// Result of attempting to enqueue an inbound value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    /// The value was appended without eviction.
    Enqueued,
    /// The oldest queued value was evicted and the new value was appended.
    DroppedOldest {
        /// Number of evicted values.
        dropped: usize,
    },
    /// The incoming value was discarded.
    DroppedNewest {
        /// Number of discarded incoming values.
        dropped: usize,
    },
    /// The queue has been closed.
    Closed,
}

/// A bounded FIFO queue with explicit overflow semantics.
#[derive(Debug)]
pub struct BoundedInboundQueue<T> {
    values: Mutex<VecDeque<T>>,
    not_empty: Notify,
    not_full: Notify,
    closed: AtomicBool,
    capacity: usize,
}

/// The unique consumer lease for a physical WebSocket's inbound queue.
#[derive(Debug)]
pub struct InboundReceiver<T> {
    queue: Arc<BoundedInboundQueue<T>>,
}

impl<T> InboundReceiver<T> {
    pub(crate) fn new(queue: Arc<BoundedInboundQueue<T>>) -> Self {
        Self { queue }
    }

    /// Receives the next value, or `None` after the queue is closed and drained.
    pub async fn recv(&mut self) -> Option<T> {
        self.queue.pop().await
    }
}

impl<T> BoundedInboundQueue<T> {
    /// Creates a queue with a non-zero capacity.
    pub fn new(capacity: usize) -> crate::Result<Self> {
        if capacity == 0 {
            return Err(crate::Error::invalid_request(
                "Inbound queue capacity must be greater than zero",
            ));
        }
        Ok(Self::with_capacity(capacity))
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            values: Mutex::new(VecDeque::with_capacity(capacity)),
            not_empty: Notify::new(),
            not_full: Notify::new(),
            closed: AtomicBool::new(false),
            capacity,
        }
    }

    /// Pushes one value using the selected backpressure strategy.
    pub async fn push(&self, value: T, strategy: BackpressureStrategy) -> PushOutcome {
        let mut pending = Some(value);
        loop {
            let notified = self.not_full.notified();
            {
                let mut values = self.values.lock();
                if self.closed.load(Ordering::Acquire) {
                    return PushOutcome::Closed;
                }
                if values.len() < self.capacity {
                    let Some(value) = pending.take() else {
                        return PushOutcome::Closed;
                    };
                    values.push_back(value);
                    self.not_empty.notify_one();
                    return PushOutcome::Enqueued;
                }
                match strategy {
                    BackpressureStrategy::Block => {}
                    BackpressureStrategy::DropNewest => {
                        return PushOutcome::DroppedNewest { dropped: 1 };
                    }
                    BackpressureStrategy::DropOldest => {
                        values.pop_front();
                        let Some(value) = pending.take() else {
                            return PushOutcome::Closed;
                        };
                        values.push_back(value);
                        self.not_empty.notify_one();
                        return PushOutcome::DroppedOldest { dropped: 1 };
                    }
                }
            }
            notified.await;
        }
    }

    /// Removes and returns the oldest value, waiting while the queue is empty.
    pub async fn pop(&self) -> Option<T> {
        loop {
            let notified = self.not_empty.notified();
            {
                let mut values = self.values.lock();
                if let Some(value) = values.pop_front() {
                    self.not_full.notify_one();
                    return Some(value);
                }
                if self.closed.load(Ordering::Acquire) {
                    return None;
                }
            }
            notified.await;
        }
    }

    /// Closes the queue and wakes all blocked producers and consumers.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.not_empty.notify_waiters();
        self.not_full.notify_waiters();
    }

    /// Returns the current number of queued values.
    pub fn len(&self) -> usize {
        self.values.lock().len()
    }

    /// Returns whether the queue currently contains no values.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the maximum number of queued values.
    pub const fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use proptest::prelude::*;

    use super::*;

    #[tokio::test]
    async fn block_waits_then_enqueues() {
        let queue = Arc::new(BoundedInboundQueue::new(1).unwrap());
        assert_eq!(
            queue.push(1, BackpressureStrategy::Block).await,
            PushOutcome::Enqueued
        );
        let producer = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.push(2, BackpressureStrategy::Block).await })
        };
        tokio::task::yield_now().await;
        assert!(!producer.is_finished());
        assert_eq!(queue.pop().await, Some(1));
        assert_eq!(producer.await.unwrap(), PushOutcome::Enqueued);
        assert_eq!(queue.pop().await, Some(2));
    }

    #[tokio::test]
    async fn block_unblocks_when_queue_closes() {
        let queue = Arc::new(BoundedInboundQueue::new(1).unwrap());
        queue.push(1, BackpressureStrategy::Block).await;
        let producer = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.push(2, BackpressureStrategy::Block).await })
        };
        tokio::task::yield_now().await;
        queue.close();
        assert_eq!(producer.await.unwrap(), PushOutcome::Closed);
    }

    #[tokio::test]
    async fn drop_newest_preserves_existing_items() {
        let queue = BoundedInboundQueue::new(2).unwrap();
        queue.push(1, BackpressureStrategy::Block).await;
        queue.push(2, BackpressureStrategy::Block).await;
        assert_eq!(
            queue.push(3, BackpressureStrategy::DropNewest).await,
            PushOutcome::DroppedNewest { dropped: 1 }
        );
        assert_eq!(queue.pop().await, Some(1));
        assert_eq!(queue.pop().await, Some(2));
    }

    #[tokio::test]
    async fn drop_oldest_removes_front_and_keeps_newest() {
        let queue = BoundedInboundQueue::new(2).unwrap();
        queue.push(1, BackpressureStrategy::Block).await;
        queue.push(2, BackpressureStrategy::Block).await;
        assert_eq!(
            queue.push(3, BackpressureStrategy::DropOldest).await,
            PushOutcome::DroppedOldest { dropped: 1 }
        );
        assert_eq!(queue.pop().await, Some(2));
        assert_eq!(queue.pop().await, Some(3));
    }

    #[tokio::test]
    async fn fifo_order_is_preserved_without_overflow() {
        let queue = BoundedInboundQueue::new(3).unwrap();
        for value in 0..3 {
            queue.push(value, BackpressureStrategy::Block).await;
        }
        for value in 0..3 {
            assert_eq!(queue.pop().await, Some(value));
        }
    }

    #[test]
    fn zero_capacity_is_rejected() {
        assert!(BoundedInboundQueue::<u8>::new(0).is_err());
    }

    proptest! {
        #[test]
        fn drop_oldest_retains_most_recent_values(values in proptest::collection::vec(any::<u16>(), 1..100), capacity in 1_usize..16) {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let queue = BoundedInboundQueue::new(capacity).unwrap();
                for value in &values {
                    queue.push(*value, BackpressureStrategy::DropOldest).await;
                    prop_assert!(queue.len() <= capacity);
                }
                let expected = &values[values.len().saturating_sub(capacity)..];
                for expected_value in expected {
                    prop_assert_eq!(queue.pop().await, Some(*expected_value));
                }
                Ok(())
            })?;
        }

        #[test]
        fn drop_newest_retains_earliest_values(values in proptest::collection::vec(any::<u16>(), 1..100), capacity in 1_usize..16) {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let queue = BoundedInboundQueue::new(capacity).unwrap();
                for value in &values {
                    queue.push(*value, BackpressureStrategy::DropNewest).await;
                    prop_assert!(queue.len() <= capacity);
                }
                for expected_value in values.iter().take(capacity) {
                    prop_assert_eq!(queue.pop().await, Some(*expected_value));
                }
                Ok(())
            })?;
        }
    }
}
