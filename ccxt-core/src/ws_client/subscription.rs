//! WebSocket subscription management.

use crate::error::{Error, Result};
use dashmap::DashMap;
use serde_json::Value;

/// Connection-local health of one desired logical subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionStatus {
    /// Desired but not sent on a live connection.
    Unavailable,
    /// Reserved for the current epoch; outbound send is in flight.
    Pending,
    /// Outbound subscribe frame was accepted by the transport.
    Sent,
    /// Venue acknowledgement matched the current connection epoch.
    Acknowledged,
    /// Transport send or venue acknowledgement failed.
    Failed,
}

/// WebSocket subscription metadata.
#[derive(Debug, Clone)]
pub struct Subscription {
    pub(crate) channel: String,
    pub(crate) symbol: Option<String>,
    pub(crate) subscribe_message: Value,
    pub(crate) unsubscribe_message: Option<Value>,
    pub(crate) reference_count: usize,
    pub(crate) last_attempt_epoch: u64,
    pub(crate) acknowledged_epoch: Option<u64>,
    pub(crate) status: SubscriptionStatus,
}

impl Subscription {
    pub(crate) fn raw(
        channel: String,
        symbol: Option<String>,
        subscribe_message: Value,
        unsubscribe_message: Option<Value>,
    ) -> Self {
        Self {
            channel,
            symbol,
            subscribe_message,
            unsubscribe_message,
            reference_count: 1,
            last_attempt_epoch: 0,
            acknowledged_epoch: None,
            status: SubscriptionStatus::Unavailable,
        }
    }
}

/// Bounded diagnostics for one desired WebSocket subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionDiagnostic {
    /// Stable subscription identity.
    pub key: String,
    /// Number of logical consumers sharing this venue subscription.
    pub reference_count: usize,
    /// Most recent connection epoch on which a send was attempted.
    pub last_attempt_epoch: u64,
    /// Epoch of the most recent successful correlated acknowledgement.
    pub acknowledged_epoch: Option<u64>,
    /// Current route availability state.
    pub status: SubscriptionStatus,
}

/// Subscription manager with capacity limits.
#[derive(Debug)]
pub struct SubscriptionManager {
    subscriptions: DashMap<String, Subscription>,
    max_subscriptions: usize,
}

impl SubscriptionManager {
    /// Creates a new subscription manager with the specified maximum capacity.
    pub fn new(max_subscriptions: usize) -> Self {
        Self {
            subscriptions: DashMap::new(),
            max_subscriptions,
        }
    }

    /// Creates a new subscription manager with the default maximum capacity (100).
    pub fn with_default_capacity() -> Self {
        Self::new(super::config::DEFAULT_MAX_SUBSCRIPTIONS)
    }

    /// Returns the maximum number of subscriptions allowed.
    #[inline]
    #[must_use]
    pub fn max_subscriptions(&self) -> usize {
        self.max_subscriptions
    }

    /// Attempts to add a subscription.
    pub fn try_add(&self, key: String, subscription: Subscription) -> Result<()> {
        if self.subscriptions.contains_key(&key) {
            self.subscriptions.insert(key, subscription);
            return Ok(());
        }

        if self.subscriptions.len() >= self.max_subscriptions {
            return Err(Error::resource_exhausted(format!(
                "Maximum subscriptions ({}) reached",
                self.max_subscriptions
            )));
        }

        self.subscriptions.insert(key, subscription);
        Ok(())
    }

    /// Acquires one logical reference and reserves at most one send per epoch.
    pub(crate) fn acquire(
        &self,
        key: String,
        mut subscription: Subscription,
        epoch: u64,
    ) -> Result<Option<Value>> {
        if let Some(mut current) = self.subscriptions.get_mut(&key) {
            if current.subscribe_message != subscription.subscribe_message {
                return Err(Error::invalid_request(format!(
                    "Subscription key {key} was reused with a different wire payload"
                )));
            }
            current.reference_count = current.reference_count.saturating_add(1);
            if epoch == 0 || current.last_attempt_epoch == epoch {
                return Ok(None);
            }
            current.last_attempt_epoch = epoch;
            current.acknowledged_epoch = None;
            current.status = SubscriptionStatus::Pending;
            return Ok(Some(current.subscribe_message.clone()));
        }

        if self.subscriptions.len() >= self.max_subscriptions {
            return Err(Error::resource_exhausted(format!(
                "Maximum subscriptions ({}) reached",
                self.max_subscriptions
            )));
        }
        let message = (epoch != 0).then(|| subscription.subscribe_message.clone());
        if epoch != 0 {
            subscription.last_attempt_epoch = epoch;
            subscription.status = SubscriptionStatus::Pending;
        }
        self.subscriptions.insert(key, subscription);
        Ok(message)
    }

    /// Releases one reference, removing the desired subscription at zero.
    pub(crate) fn release(&self, key: &str) -> Option<Subscription> {
        let mut current = self.subscriptions.get_mut(key)?;
        if current.reference_count > 1 {
            current.reference_count -= 1;
            return None;
        }
        drop(current);
        self.subscriptions
            .remove(key)
            .map(|(_, subscription)| subscription)
    }

    /// Reserves a deterministic, exactly-once replay plan for `epoch`.
    pub(crate) fn prepare_replay(&self, epoch: u64) -> Vec<(String, Value)> {
        let mut keys: Vec<_> = self
            .subscriptions
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        keys.sort_unstable();
        keys.into_iter()
            .filter_map(|key| {
                let mut subscription = self.subscriptions.get_mut(&key)?;
                if subscription.last_attempt_epoch == epoch {
                    return None;
                }
                subscription.last_attempt_epoch = epoch;
                subscription.acknowledged_epoch = None;
                subscription.status = SubscriptionStatus::Pending;
                Some((key, subscription.subscribe_message.clone()))
            })
            .collect()
    }

    pub(crate) fn record_send_result(&self, key: &str, epoch: u64, succeeded: bool) {
        if let Some(mut subscription) = self.subscriptions.get_mut(key)
            && subscription.last_attempt_epoch == epoch
        {
            subscription.status = if succeeded {
                SubscriptionStatus::Sent
            } else {
                SubscriptionStatus::Failed
            };
        }
    }

    /// Correlates a venue acknowledgement to the connection that sent it.
    pub(crate) fn acknowledge(&self, key: &str, epoch: u64, succeeded: bool) -> bool {
        let Some(mut subscription) = self.subscriptions.get_mut(key) else {
            return false;
        };
        if subscription.last_attempt_epoch != epoch {
            return false;
        }
        subscription.acknowledged_epoch = succeeded.then_some(epoch);
        subscription.status = if succeeded {
            SubscriptionStatus::Acknowledged
        } else {
            SubscriptionStatus::Failed
        };
        true
    }

    pub(crate) fn diagnostics(&self) -> Vec<SubscriptionDiagnostic> {
        let mut diagnostics: Vec<_> = self
            .subscriptions
            .iter()
            .map(|entry| SubscriptionDiagnostic {
                key: entry.key().clone(),
                reference_count: entry.reference_count,
                last_attempt_epoch: entry.last_attempt_epoch,
                acknowledged_epoch: entry.acknowledged_epoch,
                status: entry.status,
            })
            .collect();
        diagnostics.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        diagnostics
    }

    /// Removes a subscription by key.
    pub fn remove(&self, key: &str) -> Option<Subscription> {
        self.subscriptions.remove(key).map(|(_, v)| v)
    }

    /// Returns the current number of active subscriptions.
    #[inline]
    #[must_use]
    pub fn count(&self) -> usize {
        self.subscriptions.len()
    }

    /// Returns the remaining capacity for new subscriptions.
    #[inline]
    #[must_use]
    pub fn remaining_capacity(&self) -> usize {
        self.max_subscriptions
            .saturating_sub(self.subscriptions.len())
    }

    /// Checks if a subscription exists for the given key.
    #[inline]
    #[must_use]
    pub fn contains(&self, key: &str) -> bool {
        self.subscriptions.contains_key(key)
    }

    /// Returns a reference to the subscription for the given key, if it exists.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<dashmap::mapref::one::Ref<'_, String, Subscription>> {
        self.subscriptions.get(key)
    }

    /// Clears all subscriptions.
    pub fn clear(&self) {
        self.subscriptions.clear();
    }

    /// Returns an iterator over all subscriptions.
    pub fn iter(
        &self,
    ) -> impl Iterator<Item = dashmap::mapref::multiple::RefMulti<'_, String, Subscription>> {
        self.subscriptions.iter()
    }

    /// Collects all subscriptions into a vector.
    #[must_use]
    pub fn collect_subscriptions(&self) -> Vec<Subscription> {
        self.subscriptions
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Checks if the manager is at full capacity.
    #[inline]
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.subscriptions.len() >= self.max_subscriptions
    }

    /// Checks if the manager has no subscriptions.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.subscriptions.is_empty()
    }
}

impl Default for SubscriptionManager {
    fn default() -> Self {
        Self::with_default_capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subscription(key: &str) -> Subscription {
        Subscription::raw(
            key.to_string(),
            None,
            serde_json::json!({"op":"subscribe","key":key}),
            Some(serde_json::json!({"op":"unsubscribe","key":key})),
        )
    }

    #[test]
    fn duplicate_consumers_share_one_frame_and_release_by_reference_count() {
        let registry = SubscriptionManager::new(8);
        assert!(
            registry
                .acquire("book".into(), subscription("book"), 10)
                .unwrap()
                .is_some()
        );
        registry.record_send_result("book", 10, true);
        assert!(
            registry
                .acquire("book".into(), subscription("book"), 10)
                .unwrap()
                .is_none()
        );
        assert_eq!(registry.diagnostics()[0].reference_count, 2);
        assert!(registry.release("book").is_none());
        assert_eq!(registry.diagnostics()[0].reference_count, 1);
        assert!(registry.release("book").is_some());
        assert!(registry.prepare_replay(11).is_empty());
    }

    #[test]
    fn mock_transport_replays_once_per_epoch_and_tracks_partial_failure() {
        let registry = SubscriptionManager::new(8);
        registry
            .acquire("book".into(), subscription("book"), 0)
            .unwrap();
        registry
            .acquire("trades".into(), subscription("trades"), 0)
            .unwrap();

        let mut outbound = Vec::new();
        for (key, message) in registry.prepare_replay(10) {
            outbound.push(message);
            registry.record_send_result(&key, 10, key != "trades");
        }
        assert_eq!(outbound.len(), 2);
        assert!(registry.prepare_replay(10).is_empty());
        let diagnostics = registry.diagnostics();
        assert_eq!(diagnostics[0].key, "book");
        assert_eq!(diagnostics[0].status, SubscriptionStatus::Sent);
        assert_eq!(diagnostics[1].key, "trades");
        assert_eq!(diagnostics[1].status, SubscriptionStatus::Failed);

        let second_epoch = registry.prepare_replay(11);
        assert_eq!(second_epoch.len(), 2);
        assert!(registry.prepare_replay(11).is_empty());
        assert!(!registry.acknowledge("book", 10, true));
        assert!(registry.acknowledge("book", 11, true));
        assert_eq!(
            registry.diagnostics()[0].status,
            SubscriptionStatus::Acknowledged
        );
    }
}
