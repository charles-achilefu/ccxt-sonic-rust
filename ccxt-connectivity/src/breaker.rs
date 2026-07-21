use crate::{cache::epoch_ms, config::BreakerConfig};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerPhase {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug, Clone)]
pub struct CircuitBreaker {
    config: BreakerConfig,
    phase: BreakerPhase,
    consecutive_failures: u32,
    opened_at_ms: Option<u64>,
    half_open_in_flight: u32,
}

impl CircuitBreaker {
    #[must_use]
    pub fn new(config: BreakerConfig) -> Self {
        Self {
            config,
            phase: BreakerPhase::Closed,
            consecutive_failures: 0,
            opened_at_ms: None,
            half_open_in_flight: 0,
        }
    }

    #[must_use]
    pub const fn phase(&self) -> BreakerPhase {
        self.phase
    }

    pub fn allow(&mut self, now_ms: u64) -> bool {
        if self.phase == BreakerPhase::Open
            && self
                .opened_at_ms
                .is_some_and(|opened| now_ms.saturating_sub(opened) >= self.config.cooldown_ms)
        {
            self.phase = BreakerPhase::HalfOpen;
            self.half_open_in_flight = 0;
        }

        match self.phase {
            BreakerPhase::Closed => true,
            BreakerPhase::Open => false,
            BreakerPhase::HalfOpen => {
                if self.half_open_in_flight >= self.config.half_open_max_probes {
                    false
                } else {
                    self.half_open_in_flight = self.half_open_in_flight.saturating_add(1);
                    true
                }
            }
        }
    }

    pub fn record_failure(&mut self, now_ms: u64) {
        self.half_open_in_flight = self.half_open_in_flight.saturating_sub(1);
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.phase == BreakerPhase::HalfOpen
            || self.consecutive_failures >= self.config.failure_threshold
        {
            self.phase = BreakerPhase::Open;
            self.opened_at_ms = Some(now_ms);
        }
    }

    pub fn record_success(&mut self) {
        self.phase = BreakerPhase::Closed;
        self.consecutive_failures = 0;
        self.opened_at_ms = None;
        self.half_open_in_flight = self.half_open_in_flight.saturating_sub(1);
    }
}

#[derive(Debug, Default)]
pub struct CircuitRegistry {
    breakers: Mutex<BTreeMap<String, Arc<Mutex<CircuitBreaker>>>>,
}

impl CircuitRegistry {
    pub async fn get_or_create(
        &self,
        key: impl Into<String>,
        config: BreakerConfig,
    ) -> Arc<Mutex<CircuitBreaker>> {
        let key = key.into();
        let mut breakers = self.breakers.lock().await;
        breakers
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(CircuitBreaker::new(config))))
            .clone()
    }

    pub async fn allow(&self, key: &str, config: BreakerConfig) -> bool {
        let breaker = self.get_or_create(key.to_owned(), config).await;
        let mut breaker = breaker.lock().await;
        breaker.allow(epoch_ms())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_and_half_opens() {
        let mut breaker = CircuitBreaker::new(BreakerConfig {
            failure_threshold: 2,
            cooldown_ms: 10,
            half_open_max_probes: 1,
        });
        assert!(breaker.allow(0));
        breaker.record_failure(0);
        assert!(breaker.allow(1));
        breaker.record_failure(1);
        assert_eq!(breaker.phase(), BreakerPhase::Open);
        assert!(!breaker.allow(5));
        assert!(breaker.allow(20));
        breaker.record_success();
        assert_eq!(breaker.phase(), BreakerPhase::Closed);
    }
}
